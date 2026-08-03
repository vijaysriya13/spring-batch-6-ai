package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.configuration.OrchestratorProperties.FileTypeMapping;
import org.example.orchestrator.service.ManifestIngestor.Routing;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Covers the two pure functions that decide which files form a delivery: glob routing and the
 * data-file → control-file pairing rule. Both are functions of configuration only, so the
 * collaborators the ingestor needs for its DB work are not exercised here.
 */
class ManifestIngestorRoutingTest {

    private static ManifestIngestor ingestorWith(OrchestratorProperties props) {
        // route() and controlNameFor() read only `props`; the repository/partition/indexer/parser
        // collaborators are used exclusively by ingest(), which this test does not call.
        return new ManifestIngestor(props, null, null, null, null);
    }

    private static OrchestratorProperties multiType() {
        OrchestratorProperties props = new OrchestratorProperties();
        FileTypeMapping txn = new FileTypeMapping();
        txn.setGlob("transactions*.dat");
        txn.setType("TRANSACTION");
        txn.setChunkSize(10000);

        FileTypeMapping purchase = new FileTypeMapping();
        purchase.setGlob("purchases*.dat");
        purchase.setType("PURCHASE");

        props.setFileTypes(List.of(txn, purchase));
        return props;
    }

    @Test
    void routesDataFileToItsConfiguredType() {
        Routing r = ingestorWith(multiType()).route("transactions_20260618.dat");
        assertEquals("TRANSACTION", r.fileType());
        assertEquals(10000, r.chunkSize());
        assertEquals("|^|", r.delimiter());
        assertEquals(".ctl", r.controlExtension());
    }

    @Test
    void perTypeChunkSizeFallsBackToTheGlobalDefault() {
        Routing r = ingestorWith(multiType()).route("purchases_20260618.dat");
        assertEquals("PURCHASE", r.fileType());
        assertEquals(5000, r.chunkSize());
    }

    @Test
    void controlFilesAreNotRoutedAsDataFiles() {
        // The globs match the data extension, so a .ctl sitting in the same directory is ignored
        // rather than being mistaken for a data file and indexed.
        assertNull(ingestorWith(multiType()).route("transactions_20260618.ctl"));
    }

    @Test
    void unregisteredFileNamesAreNotRouted() {
        ManifestIngestor ingestor = ingestorWith(multiType());
        assertNull(ingestor.route("notes.txt"));
        assertNull(ingestor.route("transactions_20260618.csv"));
    }

    @Test
    void singleTypeFallbackAppliesWhenNoFileTypesConfigured() {
        OrchestratorProperties props = new OrchestratorProperties();  // empty file-types
        ManifestIngestor ingestor = ingestorWith(props);

        Routing r = ingestor.route("anything.dat");
        assertEquals("ACCOUNT", r.fileType());
        assertNull(ingestor.route("anything.txt"));
    }

    @Test
    void controlNameSwapsTheExtensionOnAPlainFileName() {
        ManifestIngestor ingestor = ingestorWith(multiType());
        Routing r = ingestor.route("transactions_20260618.dat");
        assertEquals("transactions_20260618.ctl",
                ingestor.controlNameFor("transactions_20260618.dat", r));
    }

    @Test
    void controlNameKeepsTheObjectKeyPrefix() {
        // COS/AWS pass a full key, and the control object lives beside the data object.
        ManifestIngestor ingestor = ingestorWith(multiType());
        Routing r = ingestor.route("transactions_20260618.dat");
        assertEquals("incoming/2026/06/transactions_20260618.ctl",
                ingestor.controlNameFor("incoming/2026/06/transactions_20260618.dat", r));
    }

    @Test
    void controlNameHandlesADottedDirectoryWithAnExtensionlessFile() {
        // The dot belongs to the directory, not the file, so nothing may be stripped from it.
        ManifestIngestor ingestor = ingestorWith(multiType());
        Routing r = ingestor.route("transactions_20260618.dat");
        assertEquals("in.bound/transactions.ctl", ingestor.controlNameFor("in.bound/transactions", r));
    }

    @Test
    void perTypeControlExtensionOverridesTheGlobalOne() {
        OrchestratorProperties props = multiType();
        props.getFileTypes().get(0).setControlExtension(".control");
        ManifestIngestor ingestor = ingestorWith(props);

        Routing r = ingestor.route("transactions_20260618.dat");
        assertEquals("transactions_20260618.control",
                ingestor.controlNameFor("transactions_20260618.dat", r));
    }
}
