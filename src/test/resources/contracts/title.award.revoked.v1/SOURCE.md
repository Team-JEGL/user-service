Copied byte for byte from platform-common `common-contracts/src/test/resources/examples/title.award.revoked.v1/`
at tag `common-contracts/v1.6.0` (2d45bcc390161ca83581ea309371547f76c34c38). All 12 examples are included.

Some `invalid-*` examples are invalid only for the strict producer schema. The consumer reads more leniently
and accepts them as a revocation:

- `invalid-unlisted-reason-code.json`: unknown reason codes are revocations (consumer rule 7).
- `invalid-causationid.json`: `causationid` is optional metadata that this consumer does not read.
- `invalid-free-text-reason.json`: extra `data` fields are ignored; no free-text reason is stored.
- `invalid-missing-revocation-id.json`: `revocationId` is not used; deduplication is by inbox and version
  (consumer rule 1).

The remaining `invalid-*` examples are rejected and go to the DLT.
