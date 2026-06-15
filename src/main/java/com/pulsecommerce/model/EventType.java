package com.pulsecommerce.model;

/**
 * The fixed vocabulary of activity kinds. Shared by both the ingestion endpoint
 * and the analytics topology, so producer and consumer agree by construction.
 */
public enum EventType {
    PAGE_VIEW,
    CLICK,
    SEARCH,
    ADD_TO_CART,
    REMOVE_FROM_CART,
    WISHLIST_ADD,
    PURCHASE
}
