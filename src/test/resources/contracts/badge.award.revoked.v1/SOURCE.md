Copied byte for byte from platform-common `common-contracts/src/test/resources/examples/badge.award.revoked.v1/`
at tag `common-contracts/v1.7.0` (d6753579f07eb8dcb69c2efd7de60a15f409396c). All 13 examples are included.

Some `invalid-*` examples are invalid only for the strict producer schema. The consumer reads more leniently
and accepts them as a revocation:

- `invalid-unlisted-reason-code.json`: unknown reason codes are revocations (consumer rule 7).
- `invalid-causationid.json`: `causationid` is optional metadata that this consumer does not read.
- `invalid-free-text-reason.json`: extra `data` fields are ignored; no free-text reason is stored or logged.
- `invalid-missing-revocation-id.json`: `revocationId` is not used; deduplication is by inbox and version
  (consumer rule 1).

The remaining `invalid-*` examples are rejected and go to the DLT.
