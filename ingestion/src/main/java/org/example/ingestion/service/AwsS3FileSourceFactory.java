package org.example.ingestion.service;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.GetObjectRequest;
import org.example.ingestion.configuration.IngestionProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;

/**
 * AWS file-source: issues an HTTP Range GET against AWS S3 to deliver exactly the bytes for a
 * single chunk. Mirrors {@link CosFileSourceFactory} (O(1) seek via {@code Range: bytes=start-end})
 * but uses the AWS SDK. {@code filePath} is the S3 object key.
 */
@Component
@ConditionalOnProperty(name = "ingestion.worker.file-source", havingValue = "AWS")
public class AwsS3FileSourceFactory implements FileSourceFactory {

    private final AmazonS3 awsS3Client;
    private final IngestionProperties props;

    public AwsS3FileSourceFactory(AmazonS3 awsS3Client, IngestionProperties props) {
        this.awsS3Client = awsS3Client;
        this.props = props;
    }

    @Override
    public InputStream openChunk(String filePath, long startByte, long endByte) throws IOException {
        GetObjectRequest req = new GetObjectRequest(props.getAwsBucket(), filePath)
                .withRange(startByte, endByte - 1); // Range header is inclusive; endByte is exclusive
        return awsS3Client.getObject(req).getObjectContent();
    }
}
