package org.example;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class PageHangTest {

  private static final int PORT = 8000;
  @Container
  static GenericContainer container = new GenericContainer<>("amazon/dynamodb-local:3.0.0")
      .withExposedPorts(PORT)
      .withCommand("-jar DynamoDBLocal.jar -inMemory -sharedDb -disableTelemetry");
  private static AwsCredentialsProvider awsCredentialsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));

  private DynamoDbAsyncClient client;

  @BeforeAll
  static void start() {
    container.start();
  }

  @BeforeEach
  void setUp() {
    client = DynamoDbAsyncClient.builder()
        .region(Region.of("local"))
        .credentialsProvider(awsCredentialsProvider)
        .endpointOverride(
            URI.create(String.format("http://%s:%d", container.getHost(), container.getMappedPort(PORT))))
        .build();

    client.createTable(CreateTableRequest.builder()
        .tableName("test")
        .keySchema(KeySchemaElement.builder().attributeName("U").keyType(KeyType.HASH).build())
        .attributeDefinitions(List.of(AttributeDefinition.builder()
            .attributeName("U")
            .attributeType(ScalarAttributeType.B).build()))
        .provisionedThroughput(ProvisionedThroughput.builder().readCapacityUnits(20L).writeCapacityUnits(20L).build())
        .build()).join();

    System.out.println("Created table");
  }

  @AfterAll
  static void stop() {
    container.stop();
  }

  private void fillData(int itemCount) {
    CompletableFuture.allOf(IntStream.range(0, itemCount)
        .mapToObj(i -> client.putItem(PutItemRequest.builder()
            .tableName("test")
            .item(Map.of("U", AttributeValue.fromB(SdkBytes.fromByteArray(randBytes(4)))))
            .build()))
        .toArray(CompletableFuture[]::new)).join();
    System.out.println("Filled data");
  }

  @Test
  // Hangs forever
  public void testItems() {
    fillData(7689);
    final AtomicLong counter = new AtomicLong();
    System.out.println("Fetching rows (hangs)");
    client.scanPaginator(ScanRequest.builder()
        .tableName("test")
        .consistentRead(true)
        .build()).items().subscribe(_ -> counter.incrementAndGet()).join();
    System.out.println(counter.get());
  }

  @Test
  public void testPagesThenItems() {
    fillData(7689);
    final AtomicLong counter = new AtomicLong();
    System.out.println("Fetching rows (does not hang)");
    client.scanPaginator(ScanRequest.builder()
        .tableName("test")
        .consistentRead(true)
        .build()).subscribe(response -> response.items().forEach(_ -> counter.incrementAndGet())).join();
    System.out.println(counter.get());
  }

  public static byte[] randBytes(int numBytes) {
    final byte[] bytes = new byte[numBytes];
    ThreadLocalRandom.current().nextBytes(bytes);
    return bytes;
  }


}