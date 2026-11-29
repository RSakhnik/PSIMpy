# Unicode resume fixtures

relations-baseline.json, paging.json and paging-ledger.sql were written by
public walk_relations and iter_search_complete on PSIMpy commit
17c8700957cd3fcbf516cfaa825aad4c6e0982a5. relations-intermediate.json was
written by walk_relations on the tree with source code from
5229b1a4072e2da485d0fb3386ef36dbef07126f.

Both operations used the synthetic clients and options in
test_persisted_unicode.py. The iterators were closed after two yields,
leaving the second row unacknowledged. The ledger SQL is the result of
sqlite3.Connection.iterdump().
