package org.example.orchestrator.configuration;

import com.ibm.cloud.objectstorage.auth.AWSCredentials;
import com.ibm.cloud.objectstorage.auth.AWSStaticCredentialsProvider;
import com.ibm.cloud.objectstorage.client.builder.AwsClientBuilder;
import com.ibm.cloud.objectstorage.oauth.BasicIBMOAuthCredentials;
import com.ibm.cloud.objectstorage.services.s3.AmazonS3;
import com.ibm.cloud.objectstorage.services.s3.AmazonS3ClientBuilder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires an IBM COS client only when {@code ingestion.orchestrator.file-source=COS}.
 * The client is reused for bucket listing and single-pass checksum+index streaming.
 */
@Configuration
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "COS")
public class CosClientConfig {

    @Bean
    public AmazonS3 cosClient(OrchestratorProperties props) {
        AWSCredentials creds = new BasicIBMOAuthCredentials(
                props.getCosApiKey(), props.getCosInstanceId());
        return AmazonS3ClientBuilder.standard()
                .withCredentials(new AWSStaticCredentialsProvider(creds))
                .withEndpointConfiguration(
                        new AwsClientBuilder.EndpointConfiguration(props.getCosEndpoint(), "us-south"))
                .withPathStyleAccessEnabled(true)
                .build();
    }
}
