package io.stargate.sgv2.jsonapi.service.schema.collections;

/** How the documents of a collection are stored and indexed. */
public enum CollectionBackend {
  /** The document plus its shredded copy in collection columns, each with an SAI index. */
  SUPER_SHREDDING,
  /** The document alone, with one JSON index on it. */
  JSON_INDEX
}
