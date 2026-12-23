"""Check the two signed partial screens again before emitting a joint observation."""

import re

from .storage import decode

_COMMON = {"k_cds_models", "k_screen_roster", "k_clinvar", "k_clinvar_reference", "k_clinvar_conditions"}
_UNMEASURED = "evidence_backed_unmeasured"


def _digest(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value)


def _release(db, arm):
    # The signed install pins the entire attached database. The annotation
    # slices differ by callset, but these five static tables must coincide.
    [(rules, catalog, journal)] = db.execute(f"""
        SELECT rule_release, k_ref_release, journal FROM {arm}_answers.main._internal_metadata
    """).fetchall()
    ledger = decode(journal)
    if ledger.get("entries") != [] or ledger.get("corrections") != []:
        return "withdrawal_history"
    pins = {}
    for entry in decode(catalog)["table_checksums"]:
        name = entry["relative_path"].split("/")[-1]
        if not name.endswith(".parquet"):
            continue
        name = name.removesuffix(".parquet")
        if name in pins or not _digest(entry["sha256"]):
            return "invalid_knowledge"
        pins[name] = entry["sha256"]
    if "k_allele_annotations" not in pins:
        return "unbound_knowledge"
    if not _COMMON <= pins.keys():
        return "incomplete_knowledge"
    records = decode(rules)["rules"]
    release = {r["rule_id"]: r for r in records}
    if len(release) != len(records):
        return "ambiguous_rule"
    return {n: pins[n] for n in _COMMON}, release


def _merge(spans):
    merged = []
    for lo, hi in sorted(spans):
        if merged and merged[-1][1] >= lo:
            merged[-1] = (merged[-1][0], max(hi, merged[-1][1]))
        else:
            merged.append((lo, hi))
    return merged


def _arm(db, arm, requests):
    bound = _release(db, arm)
    if isinstance(bound, str):
        return dict.fromkeys(requests, bound)
    pins, rules = bound
    ids = {key for screen, inputs in requests.values() for key in [screen, *inputs]}
    rows = db.execute(f"""
        SELECT claim_id, rule_class, rule_version, evidence_basis, evidence_kind, inputs, payload_json
        FROM {arm}_answers.main.claims
        WHERE claim_id IN (SELECT unnest(?)) AND status='value' AND NOT is_withdrawn
              AND reason IS NULL AND refused_by=[] AND evidence_key<>''
    """, [sorted(ids)]).fetchall()
    claims = {key: row for key, *row in rows}

    return {gene: _check(arm, gene, *request, claims, pins, rules) for gene, request in requests.items()}


def _check(arm, gene, screen, inputs, claims, pins, rules):
    rule = screen.rpartition("/")[0]
    scope = f"scope_coverage/{gene}|cds_splice|{arm.upper()}"
    if (gene == "HFE" or screen != f"{rule}/{gene}" or scope not in inputs
            or len(set(inputs)) != len(inputs) or screen not in claims or set(inputs) - claims.keys()):
        return "missing_or_invalid_input"
    digests, doses = {}, {}
    for key in [screen, *inputs]:
        kind, version, basis, evidence, parents, raw = claims[key]
        name = rule if key == screen else "scope_coverage" if key == scope else "site_call"
        spec = rules.get(name, {})
        if (spec.get("rule_class") != kind or spec.get("rule_version") != version
                or not _digest(spec.get("rule_digest"))):
            return "unbound_rule"
        digests[name] = (version, spec["rule_digest"])
        if basis != ("derived" if key == scope else _UNMEASURED):
            return "incompatible_evidence_basis"
        if evidence != ("acmg_snapshot" if key == screen else "native_observations"):
            return "incompatible_source"
        if key == screen:
            payload = decode(raw)
            witness = payload.get("coverage_witness")
            if (parents != inputs or payload["result"] != "not_met_where_checked"
                    or not _digest(witness) or payload.get("carried_identities")):
                return "invalid_screen"
            karyotype = payload["sex_karyotype"]["resolved_binary_karyotype"]
        elif key == scope:
            coverage = decode(raw)
            if coverage["assay"] != arm.upper() or coverage["complete"] is not False:
                return "invalid_scope"
        else:
            locus = key.split("/")[-1]
            if (key not in {f"site_call/{locus}", f"site_call/{arm.upper()}/{locus}"}
                    or locus in doses or raw not in ("1", "2")):
                return "invalid_parent_dose"
            doses[locus] = raw
    spans = coverage["intervals"]
    chromosomes = {c for c, _, _, _ in spans}
    if len(chromosomes) != 1:
        return "invalid_target"
    chrom = chromosomes.pop()
    if chrom in {"chrX", "chrY"}:
        if karyotype not in {"XX", "XY"}:
            return "unresolved_ploidy"
    else:
        karyotype = None
    target = _merge((lo, hi) for _, lo, hi, _ in spans)
    called = _merge((lo, hi) for _, lo, hi, state in spans if state == "callable")
    if not called or called == target:
        return "not_complementary"
    return dict(knowledge=pins, parent_doses=doses, rules=digests, witnesses=witness,
                ploidy=karyotype, contigs=chrom, targets=target), called


def _compare(sr, hifi):
    for source in (sr, hifi):
        if isinstance(source, str):
            return source
    (first, left), (second, right) = sr, hifi
    for field, value in first.items():
        if value != second[field]:
            return f"different_{field}"
    if _merge(left + right) != first["targets"]:
        return "incomplete_union"
    return None


def replay(db):
    """Use only signed source data for the independent check. Neither assay changes."""
    rows = db.execute("""
        SELECT gene, sr_claim_id, sr_inputs, hifi_claim_id, hifi_inputs
        FROM pair_screens WHERE joint_reason IS NULL
    """).fetchall()
    if not rows:
        return
    sr = _arm(db, "sr", {g: (s, a) for g, s, a, _, _ in rows})
    hf = _arm(db, "hifi", {g: (h, b) for g, _, _, h, b in rows})
    for gene in sr:
        reason = _compare(sr[gene], hf[gene])
        db.execute("UPDATE pair_screens SET joint_reason=?, joint_result=? WHERE gene=?",
                   [reason, None if reason else "not_met", gene])
