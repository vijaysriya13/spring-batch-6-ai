package org.example.orchestrator.service;

import jakarta.annotation.PostConstruct;
import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.configuration.OrchestratorProperties.DerivationConfig;
import org.example.orchestrator.configuration.OrchestratorProperties.FileTypeMapping;
import org.example.orchestrator.domain.ChunkState;
import org.example.orchestrator.domain.DerivationChunk;
import org.example.orchestrator.domain.DerivationRun;
import org.example.orchestrator.domain.DerivationState;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.DerivationChunkRepository;
import org.example.orchestrator.repository.DerivationRunRepository;
import org.example.orchestrator.repository.FileManifestRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Decides when a derived table may be rebuilt, and splits that rebuild into claimable chunks.
 *
 * <p>The orchestrator is only a scheduler here: it reads the partition table to compute key-range
 * boundaries and writes {@code derivation_run}/{@code derivation_chunk}. It never touches a
 * derived table — workers do that.
 */
@Service
public class DerivationScheduler {

    private static final Logger log = LoggerFactory.getLogger(DerivationScheduler.class);

    /** Identifiers are interpolated into SQL, since a table or column name cannot be bound. */
    private static final Pattern SAFE_IDENT = Pattern.compile("^[A-Za-z][A-Za-z0-9_]*$");

    private final OrchestratorProperties props;
    private final FileManifestRepository manifestRepo;
    private final DerivationRunRepository runRepo;
    private final DerivationChunkRepository chunkRepo;
    private final NamedParameterJdbcTemplate jdbc;

    public DerivationScheduler(OrchestratorProperties props,
                               FileManifestRepository manifestRepo,
                               DerivationRunRepository runRepo,
                               DerivationChunkRepository chunkRepo,
                               NamedParameterJdbcTemplate jdbc) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.runRepo = runRepo;
        this.chunkRepo = chunkRepo;
        this.jdbc = jdbc;
    }

    /**
     * Fail fast on configuration that would otherwise surface as a silent stall or a runtime SQL
     * error: a derivation requiring a type that cannot arrive waits forever and looks exactly
     * like a late feed, and a typo'd identifier would only show up as ORA-00904 mid-run.
     */
    @PostConstruct
    void validateConfiguration() {
        Set<String> knownTypes = props.getFileTypes().stream()
                .map(FileTypeMapping::getType)
                .collect(Collectors.toSet());

        for (DerivationConfig d : props.getDerivations()) {
            if (d.getName() == null || d.getName().isBlank()) {
                throw new IllegalStateException("A derivation is missing its name");
            }
            if (d.getRequires().isEmpty()) {
                throw new IllegalStateException(
                        "Derivation '" + d.getName() + "' declares no required file types");
            }
            for (String t : d.getRequires()) {
                if (!knownTypes.contains(t)) {
                    throw new IllegalStateException("Derivation '" + d.getName()
                            + "' requires unknown file type '" + t + "'");
                }
                if (props.landingTableForType(t) == null) {
                    throw new IllegalStateException("File type '" + t
                            + "' has no landing-table configured, required by derivation '"
                            + d.getName() + "'");
                }
                requireSafeIdentifier(props.landingTableForType(t), d.getName());
            }
            requireSafeIdentifier(d.getPartitionTable(), d.getName());
            requireSafeIdentifier(d.getPartitionColumn(), d.getName());
        }
        log.info("Validated {} derivation(s)", props.getDerivations().size());
    }

    private static void requireSafeIdentifier(String ident, String derivation) {
        if (ident == null || !SAFE_IDENT.matcher(ident).matches()) {
            throw new IllegalStateException("Derivation '" + derivation
                    + "' has an unsafe or missing SQL identifier: " + ident);
        }
    }

    /**
     * Called for each manifest that reaches COMPLETED. Evaluates every derivation that consumes
     * the completed type, and partitions the ones whose prerequisites are now all satisfied.
     */
    @Transactional
    public void onManifestCompleted(FileManifest manifest) {
        for (DerivationConfig d : props.getDerivations()) {
            if (d.getRequires().contains(manifest.getFileType())) {
                evaluate(d, manifest.getFileType());
            }
        }
    }

    private void evaluate(DerivationConfig d, String triggerType) {
        LocalDate date = maxBizDate(props.landingTableForType(triggerType));
        if (date == null) {
            return;
        }
        List<String> missing = d.getRequires().stream()
                .filter(t -> !ready(t, date))
                .sorted()
                .toList();
        if (!missing.isEmpty()) {
            log.info("Derivation {} for {} waiting on {}", d.getName(), date, missing);
            return;
        }
        if (runRepo.existsByBizDateAndName(date, d.getName())) {
            return;
        }
        partition(d, date);
    }

    /**
     * A file type is ready for date {@code d} when its landing table's latest slice is {@code d}
     * and its most recent load COMPLETED.
     *
     * <p>Both signals are needed. {@code biz_date} alone is already present while a load is still
     * running, so it cannot prove the feed finished; the manifest alone does not say which day
     * landed. Deliberately not keyed on {@code file_manifest.file_date} — {@code biz_date} is a
     * real DATE in the data, so two feeds cannot disagree on string format and hang the gate.
     */
    private boolean ready(String fileType, LocalDate d) {
        boolean loadFinished = manifestRepo.findFirstByFileTypeOrderByIdDesc(fileType)
                .map(m -> m.getStatus() == ManifestStatus.COMPLETED)
                .orElse(false);
        return loadFinished && d.equals(maxBizDate(props.landingTableForType(fileType)));
    }

    /** Table name is validated at startup, so interpolating it here is safe. */
    private LocalDate maxBizDate(String table) {
        Date v = jdbc.getJdbcTemplate()
                .queryForObject("SELECT MAX(biz_date) FROM " + table, Date.class);
        return v == null ? null : v.toLocalDate();
    }

    private void partition(DerivationConfig d, LocalDate date) {
        DerivationRun run = new DerivationRun();
        run.setBizDate(date);
        run.setName(d.getName());
        run.setState(DerivationState.PROCESSING);
        try {
            run = runRepo.saveAndFlush(run);
        } catch (DataIntegrityViolationException race) {
            // uq_derivation_run: another tick created it first. Harmless.
            return;
        }

        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("d", Date.valueOf(date))
                .addValue("sz", d.getChunkSize());

        Integer buckets = jdbc.queryForObject(
                "SELECT GREATEST(1, CEIL(COUNT(*) / :sz)) FROM %s WHERE biz_date = :d"
                        .formatted(d.getPartitionTable()), p, Integer.class);
        if (buckets == null) {
            buckets = 1;
        }

        // NTILE divides rows by POSITION in sort order, not by value, so the partition column
        // need not be sequential — gaps and arbitrary formats still yield buckets within one row
        // of each other. Only each bucket's MIN is needed: chunk i's exclusive upper bound is
        // chunk i+1's lower bound.
        List<String> bounds = jdbc.queryForList("""
                SELECT MIN(%1$s) AS lo
                  FROM (SELECT %1$s, NTILE(:n) OVER (ORDER BY %1$s) b
                          FROM %2$s WHERE biz_date = :d)
                 GROUP BY b ORDER BY b
                """.formatted(d.getPartitionColumn(), d.getPartitionTable()),
                p.addValue("n", buckets), String.class);

        if (bounds.isEmpty()) {
            run.setState(DerivationState.COMPLETED);
            run.setTotalChunks(0);
            run.setCompletedAt(Instant.now());
            runRepo.save(run);
            log.info("Derivation {} for {}: no source rows; nothing to rebuild", d.getName(), date);
            return;
        }

        List<DerivationChunk> chunks = new ArrayList<>(bounds.size());
        for (int i = 0; i < bounds.size(); i++) {
            DerivationChunk c = new DerivationChunk();
            c.setRunId(run.getId());
            c.setChunkIndex(i);
            c.setRangeStart(bounds.get(i));
            // Half-open [lo, hi). The last chunk is open-ended: a MAX-derived bound with '<'
            // would silently exclude the highest key.
            c.setRangeEnd(i + 1 < bounds.size() ? bounds.get(i + 1) : null);
            c.setState(ChunkState.PENDING);
            chunks.add(c);
        }
        chunkRepo.saveAll(chunks);

        run.setTotalChunks(chunks.size());
        runRepo.save(run);
        log.info("Derivation {} for {} partitioned into {} chunk(s)",
                d.getName(), date, chunks.size());
    }

    /**
     * Reaper tick: recover chunks whose worker died, then close out runs whose chunks are all
     * terminal. Mirrors how manifests are rolled up.
     */
    @Transactional
    public void reapAndRollUp() {
        int max = props.getMaxAttempts();
        int requeued = chunkRepo.requeueExpiredLeases(max);
        int failed = chunkRepo.failExpiredLeases(max);
        if (requeued + failed > 0) {
            log.warn("Derivation reaper: requeued {}, failed {}", requeued, failed);
        }

        for (DerivationRun r : runRepo.findByState(DerivationState.PROCESSING)) {
            long total = chunkRepo.countByRunId(r.getId());
            if (total == 0) {
                continue;
            }
            long done = chunkRepo.countByRunIdAndState(r.getId(), ChunkState.COMPLETED);
            long bad = chunkRepo.countByRunIdAndState(r.getId(), ChunkState.FAILED);
            if (done + bad < total) {
                continue;
            }
            r.setState(bad > 0 ? DerivationState.FAILED : DerivationState.COMPLETED);
            r.setCompletedAt(Instant.now());
            if (bad > 0) {
                r.setErrorMessage(bad + " chunk(s) failed");
            }
            runRepo.save(r);
            log.info("Derivation run {} ({} @ {}) -> {} ({} completed, {} failed of {})",
                    r.getId(), r.getName(), r.getBizDate(), r.getState(), done, bad, total);
        }
    }
}
