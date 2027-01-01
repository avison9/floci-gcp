package io.floci.gcp.services.datastore;

import com.google.datastore.v1.CompositeFilter;
import com.google.datastore.v1.Entity;
import com.google.datastore.v1.Filter;
import com.google.datastore.v1.Key;
import com.google.datastore.v1.KindExpression;
import com.google.datastore.v1.Mutation;
import com.google.datastore.v1.PartitionId;
import com.google.datastore.v1.PropertyFilter;
import com.google.datastore.v1.PropertyOrder;
import com.google.datastore.v1.PropertyReference;
import com.google.datastore.v1.Query;
import com.google.datastore.v1.Value;
import io.floci.core.storage.InMemoryStorage;
import io.floci.gcp.core.common.GcpException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Queries that filter on the key of an entity, and the filters a query without a kind can have. */
class DatastoreKeyFilterServiceTest {

    private static final String PROJECT = "p1";
    private static final PartitionId PARTITION = PartitionId.newBuilder().setProjectId(PROJECT).build();
    private static final Key ALICE = author("alice");

    private DatastoreService service;

    @BeforeEach
    void setUp() {
        service = new DatastoreService(new InMemoryStorage<>());
        for (Key key : List.of(ALICE, author("bob"))) {
            service.applyMutation(PROJECT, Mutation.newBuilder().setUpsert(Entity.newBuilder().setKey(key)
                    .putProperties("n", Value.newBuilder().setIntegerValue(1).build())).build(), Instant.EPOCH);
        }
    }

    @Test
    void aFilterOnTheKeyFindsThatEntity() {
        assertEquals(List.of("alice"), names(authors(keyFilter(PropertyFilter.Operator.EQUAL, ALICE))));
        assertEquals(List.of(), names(authors(keyFilter(PropertyFilter.Operator.EQUAL, author("carol")))));
    }

    @Test
    void aFilterOnTheKeyCanLeaveThatEntityOut() {
        assertEquals(List.of("bob"), names(authors(keyFilter(PropertyFilter.Operator.NOT_EQUAL, ALICE))));
    }

    @Test
    void aQueryWithoutAKindRefusesAFilterOnAProperty() {
        Filter property = filter("n", PropertyFilter.Operator.EQUAL, Value.newBuilder().setIntegerValue(1).build());
        Filter both = Filter.newBuilder().setCompositeFilter(CompositeFilter.newBuilder()
                .setOp(CompositeFilter.Operator.AND)
                .addFilters(keyFilter(PropertyFilter.Operator.HAS_ANCESTOR, ALICE)).addFilters(property)).build();

        assertRefused(Query.newBuilder().setFilter(property).build());
        assertRefused(Query.newBuilder().setFilter(both).build());
    }

    @Test
    void aQueryWithoutAKindRefusesAnOrderOtherThanTheKeyAscending() {
        assertRefused(Query.newBuilder().addOrder(order("n", PropertyOrder.Direction.ASCENDING)).build());
        assertRefused(Query.newBuilder().addOrder(order("__key__", PropertyOrder.Direction.DESCENDING)).build());
    }

    private void assertRefused(Query query) {
        GcpException refused = assertThrows(GcpException.class, () -> service.runQuery(PROJECT, PARTITION, query));
        assertEquals("INVALID_ARGUMENT", refused.getGcpStatus());
    }

    private List<String> names(Query query) {
        return service.runQuery(PROJECT, PARTITION, query).stream()
                .map(entity -> service.rebuildKey(entity).getPath(0).getName()).sorted().toList();
    }

    private static Query authors(Filter filter) {
        return Query.newBuilder().addKind(KindExpression.newBuilder().setName("Author")).setFilter(filter).build();
    }

    private static Filter keyFilter(PropertyFilter.Operator operator, Key key) {
        return filter("__key__", operator, Value.newBuilder().setKeyValue(key).build());
    }

    private static Filter filter(String property, PropertyFilter.Operator operator, Value value) {
        return Filter.newBuilder().setPropertyFilter(PropertyFilter.newBuilder()
                .setProperty(PropertyReference.newBuilder().setName(property)).setOp(operator).setValue(value)).build();
    }

    private static PropertyOrder order(String property, PropertyOrder.Direction direction) {
        return PropertyOrder.newBuilder().setProperty(PropertyReference.newBuilder().setName(property))
                .setDirection(direction).build();
    }

    private static Key author(String name) {
        return Key.newBuilder().setPartitionId(PARTITION)
                .addPath(Key.PathElement.newBuilder().setKind("Author").setName(name)).build();
    }
}
