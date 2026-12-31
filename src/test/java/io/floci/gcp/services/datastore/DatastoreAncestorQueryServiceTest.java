package io.floci.gcp.services.datastore;

import com.google.datastore.v1.Entity;
import com.google.datastore.v1.Filter;
import com.google.datastore.v1.GqlQuery;
import com.google.datastore.v1.GqlQueryParameter;
import com.google.datastore.v1.Key;
import com.google.datastore.v1.KindExpression;
import com.google.datastore.v1.Mutation;
import com.google.datastore.v1.PartitionId;
import com.google.datastore.v1.PropertyFilter;
import com.google.datastore.v1.PropertyReference;
import com.google.datastore.v1.Query;
import com.google.datastore.v1.Value;
import io.floci.core.storage.InMemoryStorage;
import io.floci.gcp.core.common.GcpException;
import io.floci.gcp.core.common.GqlParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DatastoreAncestorQueryServiceTest {

    private static final String PROJECT = "p1";
    private static final Key ALICE = key("", "Author", "alice");
    private static final Key BOB = key("", "Author", "bob");
    private static final Key POST = key("", "Author", "alice", "Post", "first");
    private static final Key COMMENT = key("", "Author", "alice", "Post", "first", "Comment", "c1");
    private static final Key POST_OF_BOB = key("", "Author", "bob", "Post", "first");

    private DatastoreService service;

    @BeforeEach
    void setUp() {
        service = new DatastoreService(new InMemoryStorage<>());
        for (Key key : List.of(ALICE, BOB, POST, COMMENT, POST_OF_BOB, key("other", "Author", "alice"))) {
            service.applyMutation(PROJECT, Mutation.newBuilder()
                    .setUpsert(Entity.newBuilder().setKey(key)).build(), Instant.now());
        }
    }

    @Test
    void aQueryWithoutAKindReturnsEveryKindOfItsNamespace() {
        assertEquals(Set.of(ALICE, BOB, POST, COMMENT, POST_OF_BOB), run(Query.getDefaultInstance()));
    }

    @Test
    void anAncestorQueryWithoutAKindReturnsTheAncestorAndAllItsDescendants() {
        assertEquals(Set.of(ALICE, POST, COMMENT),
                run(Query.newBuilder().setFilter(hasAncestor(ALICE)).build()));
    }

    @Test
    void gqlFiltersByAnAncestor() {
        assertEquals(Set.of(POST), run(GqlParser.toStructuredQuery(GqlQuery.newBuilder()
                .setQueryString("SELECT * FROM Post WHERE __key__ HAS ANCESTOR @author")
                .putNamedBindings("author", GqlQueryParameter.newBuilder()
                        .setValue(Value.newBuilder().setKeyValue(ALICE)).build()).build())));
        assertEquals(Set.of(POST), run(GqlParser.toStructuredQuery(GqlQuery.newBuilder()
                .setAllowLiterals(true)
                .setQueryString("SELECT * FROM Post WHERE __key__ HAS ANCESTOR KEY(Author, 'alice')").build())));
    }

    @Test
    void anAncestorOfAnotherNamespaceOrWithoutAPathIsRefused() {
        for (Key ancestor : List.of(key("other", "Author", "alice"), key(""))) {
            Query query = Query.newBuilder().addKind(KindExpression.newBuilder().setName("Post"))
                    .setFilter(hasAncestor(ancestor)).build();
            GcpException refused = assertThrows(GcpException.class, () -> run(query));
            assertEquals("INVALID_ARGUMENT", refused.getGcpStatus());
        }
    }

    private Set<Key> run(Query query) {
        return service.runQuery(PROJECT, PartitionId.newBuilder().setProjectId(PROJECT).build(), query).stream()
                .map(entity -> service.toProto(entity).getKey()).collect(Collectors.toSet());
    }

    private static Filter hasAncestor(Key ancestor) {
        return Filter.newBuilder().setPropertyFilter(PropertyFilter.newBuilder()
                .setProperty(PropertyReference.newBuilder().setName("__key__"))
                .setOp(PropertyFilter.Operator.HAS_ANCESTOR)
                .setValue(Value.newBuilder().setKeyValue(ancestor))).build();
    }

    private static Key key(String namespace, String... path) {
        Key.Builder key = Key.newBuilder().setPartitionId(PartitionId.newBuilder()
                .setProjectId(PROJECT).setNamespaceId(namespace));
        for (int i = 0; i < path.length; i += 2) {
            key.addPath(Key.PathElement.newBuilder().setKind(path[i]).setName(path[i + 1]));
        }
        return key.build();
    }
}
