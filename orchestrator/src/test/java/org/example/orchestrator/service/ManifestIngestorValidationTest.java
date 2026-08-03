package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.service.ManifestIngestor.Routing;
import org.example.orchestrator.util.ControlFileParser;
import org.example.orchestrator.util.CsvLineIndexer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Covers the control-total gate: what gets partitioned, what gets rejected, and — most importantly
 * — that a rejection is recoverable. Uses the real indexer and parser; only the repository and
 * partitioner are stubbed.
 */
class ManifestIngestorValidationTest {

    private static final String DATA = "1|^|a\n2|^|b\n3|^|c\n";
    private static final String FILE = "purchases_20260618.dat";

    private FileManifestRepository manifestRepo;
    private PartitionService partitionService;
    private ManifestIngestor ingestor;
    private Routing routing;
    private AtomicInteger streamOpens;
    private List<FileManifest> created;

    @BeforeEach
    void setUp() {
        OrchestratorProperties props = new OrchestratorProperties();
        manifestRepo = mock(FileManifestRepository.class);
        partitionService = mock(PartitionService.class);
        when(manifestRepo.save(any(FileManifest.class))).thenAnswer(inv -> inv.getArgument(0));

        ingestor = new ManifestIngestor(props, manifestRepo, partitionService,
                new CsvLineIndexer(), new ControlFileParser(props));
        routing = new Routing("PURCHASE", 5000, "|^|", ".ctl");
        streamOpens = new AtomicInteger();
        created = new ArrayList<>();
    }

    /** Control text with the true checksum and a caller-chosen record count. */
    private static String control(long declaredCount) {
        return "20260618|" + declaredCount + "|" + sha256(DATA);
    }

    private static String sha256(String s) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void ingest(String controlText) {
        ingestor.ingest(FILE, "/data/" + FILE, routing, controlText, () -> {
            streamOpens.incrementAndGet();
            return new ByteArrayInputStream(DATA.getBytes(StandardCharsets.UTF_8));
        }, created);
    }

    private FileManifest savedManifest() {
        var captor = org.mockito.ArgumentCaptor.forClass(FileManifest.class);
        verify(manifestRepo, org.mockito.Mockito.atLeastOnce()).save(captor.capture());
        return captor.getValue();
    }

    @Test
    void validDeliveryIsRegisteredAndPartitioned() {
        when(manifestRepo.findByFileNameAndChecksum(any(), any())).thenReturn(Optional.empty());

        ingest(control(3));

        FileManifest m = savedManifest();
        assertEquals(ManifestStatus.DISCOVERED, m.getStatus());
        assertEquals(3L, m.getDeclaredRecordCount());
        assertEquals("purchases_20260618.ctl", m.getControlFileName());
        assertEquals("20260618", m.getFileDate());
        assertEquals("|^|", m.getDelimiter());
        assertEquals(1, created.size());
        verify(partitionService).partition(any(), any());
    }

    @Test
    void recordCountMismatchIsRejectedWithoutDispatchingWork() {
        when(manifestRepo.findByFileNameAndChecksum(any(), any())).thenReturn(Optional.empty());

        ingest(control(2));   // file really has 3 records

        FileManifest m = savedManifest();
        assertEquals(ManifestStatus.FAILED, m.getStatus());
        assertTrue(m.getErrorMessage().contains("record count mismatch"), m.getErrorMessage());
        assertNotNull(m.getCompletedAt());
        assertTrue(created.isEmpty());
        verify(partitionService, never()).partition(any(), any());
    }

    @Test
    void checksumMismatchIsRejectedWithoutDispatchingWork() {
        when(manifestRepo.findByFileNameAndChecksum(any(), any())).thenReturn(Optional.empty());

        ingest("20260618|3|" + sha256("some other content"));

        FileManifest m = savedManifest();
        assertEquals(ManifestStatus.FAILED, m.getStatus());
        assertTrue(m.getErrorMessage().contains("checksum mismatch"), m.getErrorMessage());
        verify(partitionService, never()).partition(any(), any());
    }

    @Test
    void malformedControlFileIsRejectedBeforeTheDataFileIsEvenRead() {
        ingest("this is not a control line");

        assertEquals(0, streamOpens.get());
        verify(manifestRepo, never()).save(any());
        verify(partitionService, never()).partition(any(), any());
    }

    @Test
    void alreadyIngestedDeliveryIsSkippedWithoutRehashing() {
        FileManifest done = new FileManifest();
        done.setStatus(ManifestStatus.COMPLETED);
        when(manifestRepo.findByFileNameAndChecksum(any(), any())).thenReturn(Optional.of(done));

        ingest(control(3));

        // The whole point of deduping on the declared checksum: a known delivery must not be
        // re-read. A regression here silently re-hashes every file on every scan.
        assertEquals(0, streamOpens.get());
        verify(manifestRepo, never()).save(any());
        verify(partitionService, never()).partition(any(), any());
    }

    @Test
    void previouslyRejectedDeliveryRecoversWhenTheControlFileIsCorrected() {
        // The stranding case: a count mismatch leaves a FAILED manifest holding the CORRECT
        // checksum, so a corrected control file is indistinguishable from an already-seen
        // delivery. It must be re-validated, not skipped, or the file can never be ingested.
        FileManifest rejected = new FileManifest();
        rejected.setId(42L);
        rejected.setFileName(FILE);
        rejected.setChecksum(sha256(DATA));
        rejected.setStatus(ManifestStatus.FAILED);
        rejected.setErrorMessage("record count mismatch: control declares 2, data file has 3");
        when(manifestRepo.findByFileNameAndChecksum(any(), any())).thenReturn(Optional.of(rejected));

        ingest(control(3));   // corrected control file

        FileManifest m = savedManifest();
        // Reuses the same row — uq_manifest_file(file_name, checksum) forbids a second one.
        assertSame(rejected, m);
        assertEquals(42L, m.getId());
        assertEquals(ManifestStatus.DISCOVERED, m.getStatus());
        assertNull(m.getErrorMessage(), "stale rejection message must be cleared");
        assertNull(m.getCompletedAt());
        assertEquals(1, created.size());
        verify(partitionService).partition(any(), any());
    }

    @Test
    void previouslyRejectedDeliveryStaysRejectedWhenStillWrong() {
        FileManifest rejected = new FileManifest();
        rejected.setId(42L);
        rejected.setStatus(ManifestStatus.FAILED);
        when(manifestRepo.findByFileNameAndChecksum(any(), any())).thenReturn(Optional.of(rejected));

        ingest(control(2));   // still wrong

        FileManifest m = savedManifest();
        assertSame(rejected, m);
        assertEquals(ManifestStatus.FAILED, m.getStatus());
        assertTrue(m.getErrorMessage().contains("record count mismatch"), m.getErrorMessage());
        verify(partitionService, never()).partition(any(), any());
    }
}
