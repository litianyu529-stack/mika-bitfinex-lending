"""Fail-closed, policy-bound evidence for promoting the V3.6 candidate.

The certificate is a reproducible validation summary, not an authority bit.
Every read rechecks the exact policy, all scenario gates and stored digests.
"""

import hashlib
import json
import sqlite3
from decimal import Decimal, InvalidOperation

from StrategyV3 import (
    BORROW_DEPTH_POLICY_FIELDS,
    EXECUTABLE_QUICK_MODE,
    StrategyPolicyV3,
    json_decimal,
    policy_v3_with_overrides,
    validate_policy_v3,
)


ENGINE_VERSION = "event-v36-v1"
YIELD_ENGINE_VERSION = "event-yield-v1"
FULL_WINDOW_ENGINE_VERSION = "event-full-window-v1"
CERTIFICATE_KEY = "v36_validation_certificate"
YIELD_CERTIFICATE_PREFIX = "yield_validation_certificate:"
FULL_WINDOW_CERTIFICATE_PREFIX = "full_window_validation_certificate:"
DAY_MS = 86_400_000
EXPECTED_SCENARIOS = {
    f"q{queue}-delay{delay}-{repayment}": (queue, delay, repayment)
    for queue in (0, 1, 2) for delay in (60, 120) for repayment in ("contract", "calibrated")
}


def _canonical(value):
    return json.dumps(json_decimal(value), sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value):
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def canonical_policy_fingerprint(policy):
    """Match the policy fingerprint emitted by the event research report."""
    return _digest(policy if isinstance(policy, dict) else vars(policy))


def _evidence_policy_fingerprint(policy, candidate):
    payload = policy if isinstance(policy, dict) else vars(policy)
    # Existing certificates omit these disabled controls. Enabled settings must always be bound by the report.
    inert_fields = (*BORROW_DEPTH_POLICY_FIELDS, "enable_full_7d_with_legacy_pricing")
    return _digest({name: value for name, value in payload.items()
                    if name not in inert_fields or name in candidate or value is not False})


def policy_fingerprints_with_pre_v371_compatibility(policy):
    current = canonical_policy_fingerprint(policy)
    previous = _evidence_policy_fingerprint(policy, BORROW_DEPTH_POLICY_FIELDS)
    return tuple(dict.fromkeys((current, previous)))


def _decimal(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return result if result.is_finite() else None


def _number_is(value, expected):
    result = _decimal(value)
    return result is not None and result == expected


def _positive(value):
    result = _decimal(value)
    return result is not None and result > 0


def _object(value):
    return value if isinstance(value, dict) else {}


def _verified_coverage(coverage, start, end):
    """A completeness flag cannot substitute for a traversed interval union."""
    if coverage.get("complete") is not True or start is None or end is None:
        return False
    intervals = coverage.get("coveredIntervals", coverage.get("intervals"))
    if not isinstance(intervals, list):
        return False
    spans = []
    for row in intervals:
        row = _object(row)
        left = _decimal(row.get("startMs", row.get("start_ms")))
        right = _decimal(row.get("endMs", row.get("end_ms")))
        if (left is None or right is None or right < left
                or row.get("status", "COMPLETE") != "COMPLETE"):
            return False
        spans.append((left, right))
    cursor = start
    for left, right in sorted(spans):
        if left > cursor:
            return False
        cursor = max(cursor, right)
        if cursor >= end:
            return True
    return False


def _report_reasons(report, policy=None):
    report = _object(report)
    reasons = []
    yield_evidence = report.get("engineVersion") == YIELD_ENGINE_VERSION
    full_window = report.get("engineVersion") == FULL_WINDOW_ENGINE_VERSION
    observed_bids = yield_evidence or full_window
    baselines = ("A",) if full_window else ("A", "B")
    labels = (*baselines, "C")
    if report.get("engineVersion") != ENGINE_VERSION and not observed_bids:
        reasons.append("The report must use the event-v36-v1 engine.")
    selection = _object(report.get("selection"))
    if selection.get("eligibleForLiveCandidate") is not True or selection.get("candidate") != "C":
        reasons.append("The report does not approve candidate C.")
    candidate = _object(selection.get("candidatePolicy"))
    if not candidate:
        reasons.append("Candidate policy evidence is missing.")
    fingerprint = canonical_policy_fingerprint(candidate)
    try:
        parsed_candidate = policy_v3_with_overrides(StrategyPolicyV3(), candidate)
        validate_policy_v3(parsed_candidate, require_live_floors=True)
        if _evidence_policy_fingerprint(parsed_candidate, candidate) != fingerprint:
            reasons.append("Candidate parameters must include the complete canonical policy.")
    except (ValueError, TypeError, AttributeError, ArithmeticError):
        reasons.append("Candidate policy is not valid for LIVE execution.")
    if selection.get("candidatePolicyFingerprint") != fingerprint:
        reasons.append("The candidate policy fingerprint does not match its parameters.")
    if policy is not None and _evidence_policy_fingerprint(policy, candidate) != fingerprint:
        reasons.append("The active policy differs from the validated candidate.")
    if candidate.get("enable_full_7d_with_legacy_pricing", False) is not full_window:
        reasons.append("The candidate history setting does not match the validation engine.")
    if not observed_bids and (candidate.get("quick_pricing_mode") != EXECUTABLE_QUICK_MODE
                              or not _number_is(candidate.get("quick_start_premium_apr_points"), Decimal("0.10"))
                              or any(candidate.get(name) for name in BORROW_DEPTH_POLICY_FIELDS)):
        reasons.append("The candidate must use executable pricing with a 0.10 net APR point premium.")

    splits = _object(report.get("split"))
    previous_end = None
    for name, days in (("train", 60), ("validation", 15), ("test", 15)):
        split = _object(splits.get(name))
        start, end = _decimal(split.get("startMs")), _decimal(split.get("endMs"))
        valid = (start is not None and end is not None and start >= 0 and end - start == days * DAY_MS
                 and start == start.to_integral_value() and end == end.to_integral_value()
                 and _number_is(split.get("days"), days))
        if not valid or (previous_end is not None and start != previous_end):
            reasons.append(f"The {name} interval does not match the continuous 60/15/15 split.")
        previous_end = end

    if yield_evidence:
        screen = _object(report.get("trainingScreen"))
        train = _object(splits.get("train"))
        baseline = selection.get("baselinePolicyFingerprint")
        if (screen.get("candidatePolicyFingerprint") != fingerprint or not screen.get("selected")
                or screen.get("positiveGain") is not True
                or screen.get("window") != {key: train.get(key) for key in ("startMs", "endMs")}):
            reasons.append("Yield evidence must bind the candidate to the training-only selection.")
        if not isinstance(baseline, str) or len(baseline) != 64 or baseline == fingerprint:
            reasons.append("Yield evidence must identify a distinct current baseline policy.")
    if full_window:
        baseline = _object(selection.get("baselinePolicy"))
        if (baseline != {**candidate, "enable_full_7d_with_legacy_pricing": False}
                or selection.get("baselinePolicyFingerprint") != canonical_policy_fingerprint(baseline)
                or selection.get("signalModes") != {"A": "legacy_20k", "C": "full_7d"}):
            reasons.append("The window-only comparison must bind both policies and change only the history input.")
    version_ids = {"A": str(selection.get("baselinePolicyFingerprint") or "")[:16], "C": fingerprint[:16]}

    data = _object(report.get("data"))
    if not _verified_coverage(
        _object(data.get("tradeCoverage")),
        _decimal(_object(splits.get("train")).get("startMs")),
        _decimal(_object(splits.get("test")).get("endMs")),
    ):
        reasons.append("Verified historical trade coverage is incomplete.")
    train_start = _decimal(_object(splits.get("train")).get("startMs"))
    if full_window and (train_start is None or not _verified_coverage(
        _object(data.get("warmupTradeCoverage")), train_start - 7 * DAY_MS, train_start,
    )):
        reasons.append("Verified trade coverage must include the seven-day warmup.")
    coverage = _object(data.get("bookCoverage"))
    for name in ("validation", "test"):
        row = _object(coverage.get(name))
        fresh, natural = _decimal(row.get("freshMs")), _decimal(row.get("freshNaturalDays"))
        if (row.get("meetsMinimum") is not True or fresh is None or fresh < 7 * DAY_MS
                or fresh > 15 * DAY_MS or natural is None or natural < 7 or natural > 16
                or natural != natural.to_integral_value()):
            reasons.append(f"The {name} split needs seven fresh-book days across seven natural days.")

    comparison = _object(report.get("comparison"))
    if comparison.get("strategyLabels") != list(labels):
        reasons.append("The comparison must contain the fixed strategies for this engine.")
    rows = comparison.get("scenarioResults")
    if not isinstance(rows, list):
        rows = []
    ids = [row.get("id") if isinstance(row, dict) else None for row in rows]
    if len(rows) != 12 or len({str(value) for value in ids}) != 12 or set(map(str, ids)) != set(EXPECTED_SCENARIOS):
        reasons.append("All twelve unique queue/delay/repayment scenarios are required.")
    scenarios = _object(report.get("scenarios"))
    if set(scenarios) != set(EXPECTED_SCENARIOS):
        reasons.append("Detailed evidence for all twelve scenarios is required.")

    for row in rows:
        row = _object(row)
        identity = row.get("id")
        if not isinstance(identity, str) or identity not in EXPECTED_SCENARIOS:
            continue
        evidence = _object(scenarios.get(identity))
        assumptions = _object(evidence.get("assumptions"))
        queue, delay, repayment = EXPECTED_SCENARIOS[identity]
        if (not _number_is(assumptions.get("queue_multiplier"), queue)
                or not _number_is(assumptions.get("delay_seconds"), delay)
                or assumptions.get("repayment_mode") != repayment
                or not _number_is(assumptions.get("control_seconds"), 60)
                or not _number_is(assumptions.get("seed"), 307)
                or (observed_bids and assumptions.get("match_observed_bids") is not True)
                or (full_window and not _number_is(assumptions.get("fresh_book_seconds"), 60))):
            reasons.append(f"{identity}: execution assumptions do not match the declared scenario.")
        if (row.get("available") is not True or row.get("pass") is not True
                or evidence.get("dataUsable") is not True or evidence.get("passed") is not True):
            reasons.append(f"{identity}: unavailable or failed scenarios cannot approve promotion.")
        variants = _object(evidence.get("variants"))
        if set(variants) != set(labels):
            reasons.append(f"{identity}: missing strategy metrics.")
        for label in labels:
            detail = _object(variants.get(label))
            if observed_bids and label in version_ids and detail.get("versionId") != version_ids[label]:
                reasons.append(f"{identity}/{label}: the policy must match the frozen comparison.")
            quality = _object(detail.get("dataQuality"))
            if (quality.get("historicalBook") is not True or quality.get("repaymentCalibrationUsable") is not True
                    or quality.get("tradeCoverageComplete") is not True
                    or (observed_bids and quality.get("matchedObservedBids") is not True)
                    or (full_window and label == "C" and not _number_is(quality.get("windowFallbackDecisions"), 0))):
                reasons.append(f"{identity}/{label}: historical book or repayment evidence is unusable.")
        for baseline in baselines:
            detail = _object(_object(evidence.get("comparisons")).get(baseline))
            if detail.get("passed") is not True:
                reasons.append(f"{identity}/{baseline}: the detailed comparison did not pass.")
            for name in ("validation", "test"):
                gain = _decimal(_object(row.get(name)).get(baseline))
                candidate_return = _decimal(_object(_object(_object(variants.get("C")).get("metrics")).get(name))
                                            .get("returnOnPrincipalTime"))
                baseline_return = _decimal(_object(_object(_object(variants.get(baseline)).get("metrics"))
                                                   .get(name)).get("returnOnPrincipalTime"))
                detailed_gain = _decimal(detail.get(f"{name}Gain"))
                if (gain is None or gain <= 0 or candidate_return is None or baseline_return is None
                        or gain != candidate_return - baseline_return or gain != detailed_gain):
                    reasons.append(f"{identity}/{baseline}: {name} gain must be positive and match strategy metrics.")
            bootstrap = _object(_object(row.get("bootstrap")).get(baseline))
            lower, median, upper = (_decimal(bootstrap.get(key)) for key in ("lower", "median", "upper"))
            if (not _positive(lower) or median is None or upper is None or not lower <= median <= upper
                    or not _number_is(bootstrap.get("blockDays"), 3)
                    or not _number_is(bootstrap.get("iterations"), 2000)
                    or not _number_is(bootstrap.get("seed"), 307)
                    or _decimal(bootstrap.get("samples")) is None
                    or not (15 if full_window else 7) <= _decimal(bootstrap["samples"]) <= 15):
                reasons.append(f"{identity}/{baseline}: the paired 3-day/2000-draw/seed-307 confidence gate failed.")
            if bootstrap != _object(detail.get("pairedMovingBlock95")):
                reasons.append(f"{identity}/{baseline}: bootstrap summary differs from detailed evidence.")
    return reasons


def _validation_evidence(report):
    """Retain every gate input without storing all replay events and daily state."""
    scenarios = {}
    yield_evidence = report["engineVersion"] == YIELD_ENGINE_VERSION
    full_window = report["engineVersion"] == FULL_WINDOW_ENGINE_VERSION
    for identity, row in report["scenarios"].items():
        scenarios[identity] = {
            "assumptions": row["assumptions"], "dataUsable": row["dataUsable"], "passed": row["passed"],
            "comparisons": row["comparisons"],
            "variants": {
                label: {"metrics": {name: {"returnOnPrincipalTime": variant["metrics"][name]["returnOnPrincipalTime"]}
                                     for name in ("validation", "test")},
                        "dataQuality": variant["dataQuality"],
                        **({"versionId": variant["versionId"]} if yield_evidence or full_window else {})}
                for label, variant in row["variants"].items()
            },
        }
    selection = report["selection"]
    evidence = {
        "engineVersion": report["engineVersion"], "split": report["split"],
        "data": {"tradeCoverage": report["data"]["tradeCoverage"],
                 "bookCoverage": {name: report["data"]["bookCoverage"][name]
                                  for name in ("validation", "test")}},
        "selection": {key: selection[key] for key in (
            "candidate", "candidatePolicy", "candidatePolicyFingerprint", "eligibleForLiveCandidate"
        )},
        "comparison": report["comparison"], "scenarios": scenarios,
    }
    if yield_evidence:
        screen = report["trainingScreen"]
        evidence["trainingScreen"] = {
            key: screen[key] for key in ("selected", "window", "candidatePolicyFingerprint", "positiveGain")
        }
        evidence["selection"]["baselinePolicyFingerprint"] = selection["baselinePolicyFingerprint"]
    if full_window:
        evidence["data"]["warmupTradeCoverage"] = report["data"]["warmupTradeCoverage"]
        evidence["selection"].update({key: selection[key] for key in (
            "baselinePolicy", "baselinePolicyFingerprint", "signalModes",
        )})
    return json.loads(_canonical(evidence))


def create_validation_certificate(store, report, policy=None):
    """Persist a certificate only after all independent promotion gates pass."""
    try:
        normalized = json.loads(_canonical(report))
    except (TypeError, ValueError) as error:
        raise ValueError("V3.6 validation rejected: report is not valid JSON data.") from error
    reasons = _report_reasons(normalized, policy)
    if reasons:
        raise ValueError("V3.6 validation rejected: " + " ".join(reasons))
    evidence = _validation_evidence(normalized)
    certificate = {
        "certificateVersion": 1, "engineVersion": normalized["engineVersion"], "createdAtMs": store._now_ms(),
        "policyFingerprint": normalized["selection"]["candidatePolicyFingerprint"],
        "reportDigest": _digest(normalized), "evidence": evidence, "evidenceDigest": _digest(evidence),
    }
    certificate["certificateDigest"] = _digest(certificate)
    key = CERTIFICATE_KEY
    if certificate["engineVersion"] == YIELD_ENGINE_VERSION:
        key = YIELD_CERTIFICATE_PREFIX + certificate["policyFingerprint"]
    elif certificate["engineVersion"] == FULL_WINDOW_ENGINE_VERSION:
        key = FULL_WINDOW_CERTIFICATE_PREFIX + certificate["policyFingerprint"]
    with store.transaction(immediate=True) as connection:
        connection.execute(
            """INSERT INTO schema_meta(key,value) VALUES(?,?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (key, _canonical(certificate)),
        )
    return certificate


def validation_status(store, policy):
    """Read-only validation; missing, malformed or stale-policy evidence fails closed."""
    result = {"approved": False, "reasons": [], "policyFingerprint": None,
              "reportDigest": None, "certifiedAtMs": None}
    try:
        result["policyFingerprint"] = canonical_policy_fingerprint(policy)
        full_window = policy.enable_full_7d_with_legacy_pricing
        keys = (FULL_WINDOW_CERTIFICATE_PREFIX + result["policyFingerprint"],) if full_window else (
            *(YIELD_CERTIFICATE_PREFIX + fp for fp in policy_fingerprints_with_pre_v371_compatibility(policy)),
            CERTIFICATE_KEY,
        )
        with store.read_connection() as connection:
            for key in keys:
                row = connection.execute("SELECT value FROM schema_meta WHERE key=?", (key,)).fetchone()
                if row is not None:
                    break
        if row is None:
            result["reasons"] = ["No validation certificate is installed for this strategy."]
            return result
        certificate = _object(json.loads(row[0]))
        reasons = result["reasons"]
        if type(certificate.get("certificateVersion")) is not int or certificate["certificateVersion"] != 1:
            reasons.append("Unsupported validation certificate version.")
        allowed_engines = {FULL_WINDOW_ENGINE_VERSION} if full_window else {ENGINE_VERSION, YIELD_ENGINE_VERSION}
        if certificate.get("engineVersion") not in allowed_engines:
            reasons.append("The certificate does not use the required event engine for this strategy.")
        digest_payload = {key: value for key, value in certificate.items() if key != "certificateDigest"}
        if certificate.get("certificateDigest") != _digest(digest_payload):
            reasons.append("The validation certificate digest does not match its contents.")
        evidence = _object(certificate.get("evidence"))
        if certificate.get("engineVersion") != evidence.get("engineVersion"):
            reasons.append("The certificate engine does not match its evidence.")
        if certificate.get("evidenceDigest") != _digest(evidence):
            reasons.append("The validation evidence digest does not match its contents.")
        candidate = _object(_object(evidence.get("selection")).get("candidatePolicy"))
        if certificate.get("policyFingerprint") != _evidence_policy_fingerprint(policy, candidate):
            reasons.append("The active policy differs from the validation certificate.")
        if certificate.get("policyFingerprint") != _object(evidence.get("selection")).get("candidatePolicyFingerprint"):
            reasons.append("The certificate policy does not match its evidence.")
        report_digest = certificate.get("reportDigest")
        if not isinstance(report_digest, str) or len(report_digest) != 64 or any(
            char not in "0123456789abcdef" for char in report_digest
        ):
            reasons.append("The source report digest is missing or invalid.")
        reasons.extend(_report_reasons(evidence, policy))
        result.update(approved=not reasons, reportDigest=report_digest, certifiedAtMs=certificate.get("createdAtMs"))
    except (TypeError, ValueError, KeyError, AttributeError, ArithmeticError, sqlite3.Error) as error:
        result["reasons"].append(f"Malformed V3.6 validation evidence: {type(error).__name__}.")
    return result
