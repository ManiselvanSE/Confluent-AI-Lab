package io.confluent.lab.fraud.enrich;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 2 lookup: retrieve the FEMA policy sections relevant to a flagged claim (RAG).
 *
 * <ol>
 *   <li>Build a query from the claim's notable facts + its narrative.
 *   <li>Embed it through agentgateway's {@code embed-model} alias (non-blocking HTTP), as
 *       workload identity {@code claims-enricher} -- the same gateway, and the same embedding
 *       model, that indexed the corpus.
 *   <li>{@code $vectorSearch} MongoDB {@code fema.policy_sections} for the top-k sections.
 * </ol>
 *
 * <p>Async I/O keeps many claims in flight without blocking the stream. A failed or slow lookup
 * never fails the job: the claim is passed on with no policy context, and the agent says so.
 */
public class PolicyLookup extends RichAsyncFunction<String, String> {
    private static final Logger LOG = LoggerFactory.getLogger(PolicyLookup.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String mongoUri;
    private final String gatewayUrl;
    private final String identity;
    private final int topK;

    private transient MongoClient client;
    private transient MongoCollection<Document> sections;
    private transient ExecutorService mongoPool;
    private transient HttpClient http;

    public PolicyLookup(String mongoUri, String gatewayUrl, String identity, int topK) {
        this.mongoUri = mongoUri;
        this.gatewayUrl = gatewayUrl.endsWith("/") ? gatewayUrl.substring(0, gatewayUrl.length() - 1) : gatewayUrl;
        this.identity = identity;
        this.topK = topK;
    }

    @Override
    public void open(OpenContext openContext) {
        client = MongoClients.create(mongoUri);
        sections = client.getDatabase("fema").getCollection("policy_sections");
        mongoPool = Executors.newFixedThreadPool(8);
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    @Override
    public void close() {
        if (mongoPool != null) mongoPool.shutdownNow();
        if (client != null) client.close();
    }

    @Override
    public void asyncInvoke(String claimJson, ResultFuture<String> resultFuture) {
        JsonNode claim = parse(claimJson);
        embed(queryText(claim))
                .thenApplyAsync(this::search, mongoPool)
                .whenComplete(
                        (hits, err) -> {
                            if (err != null) LOG.warn("policy lookup failed; passing claim on without context", err);
                            resultFuture.complete(
                                    Collections.singleton(withContext(claim, err == null ? hits : List.of())));
                        });
    }

    @Override
    public void timeout(String claimJson, ResultFuture<String> resultFuture) {
        LOG.warn("policy lookup timed out");
        resultFuture.complete(Collections.singleton(withContext(parse(claimJson), List.of())));
    }

    /** The claim's notable facts in words, then its narrative: what the policies talk about. */
    static String queryText(JsonNode c) {
        StringBuilder q = new StringBuilder("Disaster assistance claim for ")
                .append(c.path("assistance_type").asText().toLowerCase(Locale.ROOT).replace('_', ' '))
                .append(", $").append(Math.round(c.path("claim_amount").asDouble())).append(". ");
        if (!c.path("is_primary_residence").asBoolean(true)) q.append("Not the applicant's primary residence. ");
        String use = c.path("property_use").asText();
        if (use.equals("VACATION_HOME") || use.equals("RENTAL_PROPERTY") || use.equals("BUSINESS")) {
            q.append("Property use: ").append(use.toLowerCase(Locale.ROOT).replace('_', ' ')).append(". ");
        }
        if (!c.path("assessment_source").asText().equals("FEMA_INSPECTION")) {
            q.append("No FEMA inspection; damage based on ")
                    .append(c.path("assessment_source").asText().toLowerCase(Locale.ROOT).replace('_', ' ')).append(". ");
        }
        if (c.path("insurance_payout").asDouble() > 0) q.append("Insurance has paid part or all of the loss. ");
        if (c.path("damage_predates_disaster").asBoolean(false)) q.append("Damage existed before the disaster. ");
        if (c.path("shared_bank_account_applicants").asInt(1) > 1) {
            q.append("Payment bank account shared by several applicants. ");
        }
        if (!c.path("duplicate_of_claim_id").isNull() && !c.path("duplicate_of_claim_id").asText().isEmpty()) {
            q.append("Possible duplicate of an earlier claim. ");
        }
        return q.append(c.path("claim_narrative").asText()).toString();
    }

    private CompletableFuture<List<Double>> embed(String text) {
        ObjectNode body = MAPPER.createObjectNode().put("model", "embed-model").put("input", text);
        HttpRequest req = HttpRequest.newBuilder(URI.create(gatewayUrl + "/v1/embeddings"))
                .timeout(Duration.ofSeconds(30))
                .header("content-type", "application/json")
                .header("x-agent-id", identity)
                .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
                .build();
        return http.sendAsync(req, HttpResponse.BodyHandlers.ofString())
                .thenApply(r -> {
                    if (r.statusCode() != 200) {
                        throw new IllegalStateException("embed-model HTTP " + r.statusCode() + ": " + r.body());
                    }
                    List<Double> v = new ArrayList<>();
                    for (JsonNode d : parse(r.body()).path("data").path(0).path("embedding")) v.add(d.asDouble());
                    return v;
                });
    }

    private List<Document> search(List<Double> vector) {
        List<Document> pipeline = List.of(
                new Document("$vectorSearch",
                        new Document("index", "policy_vec_idx")
                                .append("path", "embedding")
                                .append("queryVector", vector)
                                .append("numCandidates", 50)
                                .append("limit", topK)),
                new Document("$project",
                        new Document("_id", 0)
                                .append("section_id", 1)
                                .append("title", 1)
                                .append("text", 1)
                                .append("score", new Document("$meta", "vectorSearchScore"))));
        return sections.aggregate(pipeline).into(new ArrayList<>());
    }

    private static String withContext(JsonNode claim, List<Document> hits) {
        ObjectNode out = (ObjectNode) claim.deepCopy();
        ArrayNode ctx = out.putArray("policy_context");
        for (Document h : hits) {
            Object score = h.get("score");
            ctx.addObject()
                    .put("section_id", h.getString("section_id"))
                    .put("title", h.getString("title"))
                    .put("text", h.getString("text"))
                    .put("score", score instanceof Number ? Math.round(((Number) score).doubleValue() * 1000) / 1000.0 : 0.0);
        }
        out.put("enriched_at", System.currentTimeMillis());
        return out.toString();
    }

    private static JsonNode parse(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (Exception e) {
            throw new IllegalArgumentException("bad JSON: " + json, e);
        }
    }
}
