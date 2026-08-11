package org.example.orchestrator.repository;

import org.example.orchestrator.domain.DerivationRun;
import org.example.orchestrator.domain.DerivationState;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDate;
import java.util.List;

public interface DerivationRunRepository extends JpaRepository<DerivationRun, Long> {

    boolean existsByBizDateAndName(LocalDate bizDate, String name);

    List<DerivationRun> findByState(DerivationState state);

    List<DerivationRun> findByStateIn(List<DerivationState> states);
}
