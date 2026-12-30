Copied byte for byte from ai-team `contracts/common-platform/v0.1.0-draft/reward-service/events/examples/title.award.granted.v1/`
at commit 777bb6c186bb2b6df9c6c8ddbb60c5bed7370a05 (D-V41-132). Only the `definitionExposure` examples are included.

Some `invalid-*` examples are invalid only for the strict producer schema. The consumer reads more leniently:

- `invalid-definition-exposure-unknown-visibility.json`: an unknown `visibility` string is read as `HIDDEN`.
- `invalid-definition-exposure-additional-property.json`: extra fields are ignored.

The remaining `invalid-*` examples are rejected and go to the DLT.
