# Reference

Exact behaviour, for when you need a specific command, key, state or limit.
The guides link here; these pages do not repeat the guides.

<div class="grid cards" markdown>

-   **CLI (`vtopctl`)**

    ---

    The engine commands, and how `vtopctl run` stops.

    [:octicons-arrow-right-24: CLI](cli.md)

-   **`config.yaml`**

    ---

    Every key, its default and its meaning.

    [:octicons-arrow-right-24: Config reference](../configure/reference.md)

-   **Archive path**

    ---

    Sources, formats, the manifest, upload backends, replay, metrics.

    [:octicons-arrow-right-24: Archive path](archive-path.md)

-   **Known limitations**

    ---

    What VTOP does not do yet.

    [:octicons-arrow-right-24: Limitations](limitations.md)

-   **Compatibility**

    ---

    What each format promises, how it may change, and which upgrades and
    downgrades are supported.

    [:octicons-arrow-right-24: Compatibility policy](compatibility.md)

-   **Data-safety register**

    ---

    Every data-safety bug found so far: introduced, found, fixed.

    [:octicons-arrow-right-24: Register](data-safety-register.md)

-   **Component status**

    ---

    Production, preview or experimental for each component, with the
    evidence and the criteria still open, as the maintainer confirmed them.

    [:octicons-arrow-right-24: Component status](component-status.md)

-   **1.0 release gate**

    ---

    Every criterion of the production-readiness bar, met, partial or not
    met, with its evidence and the date it was checked.

    [:octicons-arrow-right-24: Release gate](release-gate.md)

-   **Security review brief**

    ---

    The scope, threat model, test setup and findings process for the
    independent security review.

    [:octicons-arrow-right-24: Scope and brief](security-review-brief.md)

-   **Tamper evidence**

    ---

    Each anti-tamper feature, the tampering it catches, what it does not, and
    the test that shows both.

    [:octicons-arrow-right-24: Tamper evidence](tamper-evidence.md)

-   **Compliance control mapping**

    ---

    SEC 17a-4(f), PCI DSS 10, HIPAA, SOX, ISO 27001 and NIST 800-53
    requirements, mapped to what VTOP, the store and the operator each
    provide, and the known gaps.

    [:octicons-arrow-right-24: Control mapping](compliance-mapping.md)

-   **Protocol**

    ---

    The normative draft: states, the commit rule, naming, verification.

    [:octicons-arrow-right-24: Protocol](../VTOP_PROTOCOL_DRAFT.md)

-   **Design documents**

    ---

    The full [architecture](../ARCHITECTURE.md),
    [Production HA](../PRODUCTION_HA.md) design and status,
    [security model](../SECURITY_MODEL.md),
    [native broker architecture](../NATIVE_BROKER_ARCHITECTURE.md) and
    [comparison](../COMPARISON.md).

</div>

Every `vtopctl` and `vtop-node` command also documents itself:
`vtopctl <command> --help`.
