package org.example.ingestion.service;

import com.ibm.cloud.objectstorage.services.s3.AmazonS3;
import com.ibm.cloud.objectstorage.services.s3.model.GetObjectRequest;
import org.example.ingestion.configuration.IngestionProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;

/**
 * COS file-source: issues an HTTP Range GET against IBM Cloud Object Storage to deliver
 * exactly the bytes for a single chunk. No sequential skipping; O(1) seek via the
 * {@code Range: bytes=startByte-(endByte-1)} header.
 */
@Component
@ConditionalOnProperty(name = "ingestion.worker.file-source", havingValue = "COS")
public class CosFileSourceFactory implements FileSourceFactory {

    private final AmazonS3 cosClient;
    private final IngestionProperties props;

    public CosFileSourceFactory(AmazonS3 cosClient, IngestionProperties props) {
        this.cosClient = cosClient;
        this.props = props;
    }

    @Override
    public InputStream openChunk(String filePath, long startByte, long endByte) throws IOException {
        // filePath stores the COS object key (set by CosFileDiscoveryService)
        GetObjectRequest req = new GetObjectRequest(props.getCosBucket(), filePath)
                .withRange(startByte, endByte - 1);  // Range header is inclusive; endByte is exclusive
        return cosClient.getObject(req).getObjectContent();
    }
}
