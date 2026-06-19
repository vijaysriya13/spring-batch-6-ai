package org.example.orchestrator.configuration;

import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires an AWS S3 client only when {@code ingestion.orchestrator.file-source=AWS}. Parallel to
 * {@link CosClientConfig} but using the real AWS SDK ({@code com.amazonaws.*}) and AWS key
 * credentials. The bean type ({@code com.amazonaws.services.s3.AmazonS3}) differs from the COS
 * client's type, so the two never collide on the classpath.
 */
@Configuration
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "AWS")
public class AwsS3ClientConfig {

    @Bean
    public AmazonS3 awsS3Client(OrchestratorProperties props) {
        BasicAWSCredentials creds = new BasicAWSCredentials(props.getAwsAccessKey(), props.getAwsSecretKey());
        AmazonS3ClientBuilder builder = AmazonS3ClientBuilder.standard()
                .withCredentials(new AWSStaticCredentialsProvider(creds));

        if (props.getAwsEndpoint() == null || props.getAwsEndpoint().isBlank()) {
            // Real AWS: let the SDK derive the standard endpoint from the region.
            builder.withRegion(props.getAwsRegion());
        } else {
            // S3-compatible emulator (LocalStack/MinIO): explicit endpoint + path-style.
            builder.withEndpointConfiguration(
                            new AwsClientBuilder.EndpointConfiguration(props.getAwsEndpoint(), props.getAwsRegion()))
                    .withPathStyleAccessEnabled(props.isAwsPathStyleAccess());
        }
        return builder.build();
    }
}
