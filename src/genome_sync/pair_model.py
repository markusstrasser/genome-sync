"""Shared SR and HiFi fingerprint likelihoods. Inputs are independently bound by each caller."""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class PairIdentity:
    verdict: Literal["not_compared", "uncovered", "same_donor", "discordant"]
    sites: int
    informative: int
    discordant: int
    chromosomes: int
    log_e_same: float
    log_e_swap: float
    evidence_key: str


# Archived MATH-5 constants. These are method parameters, not a measured error guarantee.
IDENTITY_LOG_THRESHOLD = math.log(1e9)
_SELF_ERRORS = (0.001, 0.00431, 0.01)
_KAPPA = {"self": (0., 0., 1.), "siblings": (.25, .5, .25), "parent": (0., 1., 0.),
          "second": (.5, .5, 0.), "unrelated": (1., 0., 0.)}
type Selection = Literal["union", "panel"]
type Triple = tuple[float, float, float]
type Marker = tuple[str, int, float, bool]


def _emissions(p: float, error: float, union: bool) -> tuple[Triple, Triple]:
    """Joint agreement and ascertainment mass under 0, 1, 2 shared alleles.

    For the symmetric three-genotype error kernel s I + b 11', only the
    trace, the (0,0) cell and the shared marginal P(0) are needed.
    """
    q, b, s = 1 - p, error / 2, 1 - 1.5 * error
    agree = (q**4 + 4 * (p*q)**2 + p**4, 1 - 2*p*q, 1.)
    ref_pair = (q**4, q**3, q**2)
    kept, joint = [], []
    for trace, zero in zip(agree, ref_pair, strict=True):
        omitted = (s*s*zero + 2*b*s*q*q + b*b) if union else 0.
        kept.append(1 - omitted)
        joint.append(s*s*trace + 2*s*b + 3*b*b - omitted)
    return (joint[0], joint[1], joint[2]), (kept[0], kept[1], kept[2])


def _transition(alpha: Triple, distance_bp: int, siblings: bool) -> Triple:
    # Haldane transition, 1 cM/Mb. Siblings share two independent inheritance paths.
    flip = -0.5 * math.expm1(-4e-8 * distance_bp)
    stay = 1 - flip
    a, b, c = alpha
    if not siblings:
        return a*stay + b*flip, a*flip + b*stay, 0.
    cross = stay * flip
    return (a*stay**2 + b*cross + c*flip**2,
            2*(a+c)*cross + b*(1-2*cross),
            a*flip**2 + b*cross + c*stay**2)


def _log_mean(logs: list[float]) -> float:
    peak = max(logs)
    return peak + math.log(math.fsum(math.exp(x - peak) for x in logs) / len(logs))


def _identity_scores(markers: list[Marker], selection: Selection) -> tuple[float, float]:
    union = selection == "union"
    self_logs, alternatives, swap = [], [], []
    for error in (0., *_SELF_ERRORS):
        emissions = {p: _emissions(p, error, union) for p in {row[2] for row in markers}}

        def forward(
            model: str,
            mode: Literal["joint", "ascertainment", "conditional"],
            table=emissions,
        ) -> float:
            linked = model in ("siblings", "second")
            alpha = _KAPPA[model]
            log_likelihood, last_contig, last_pos = 0., "", 0
            for contig, pos, frequency, same in markers:
                if last_contig != contig:
                    alpha = _KAPPA[model]
                elif linked:
                    alpha = _transition(alpha, pos - last_pos, model == "siblings")
                last_contig, last_pos = contig, pos
                agreement, mass = table[frequency]
                weights = []
                for prior, yes, total in zip(alpha, agreement, mass, strict=True):
                    likelihood = yes if same else total - yes
                    if mode == "conditional":
                        likelihood /= total
                    elif mode == "ascertainment":
                        likelihood = total
                    weights.append(prior * max(1e-300, likelihood))
                scale = math.fsum(weights)
                alpha = weights[0] / scale, weights[1] / scale, weights[2] / scale
                log_likelihood += math.log(scale)
            return log_likelihood

        if error:
            self_logs.append(forward("self", "conditional"))
        for model in ("siblings", "parent", "second", "unrelated"):
            scores = [forward(model, "conditional")]
            if union and model in ("siblings", "second"):
                # Retain both the unobserved double-reference and fixed-set
                # ascertainment models. Conditioning alone can erase the sibling floor.
                scores.append(forward(model, "joint") - forward(model, "ascertainment"))
            alternatives.extend(scores)
            if error == 0.00431:
                swap.append(_log_mean(scores))
    return _log_mean(self_logs) - max(alternatives), _log_mean(swap) - max(self_logs)


AUTOSOMES = frozenset(f"chr{i}" for i in range(1, 23))
type Doses = tuple[str, int, float, int, int]


def evaluate(sites: Iterable[Doses], selection: Selection, key: str) -> PairIdentity:
    """Compare observed, diploid, biallelic SNVs. Never infer a missing dose."""
    if selection not in ("panel", "union"):
        raise ValueError("invalid identity selection")
    markers: list[Marker] = []
    positions = set()
    informative = discordant = 0
    for contig, pos, frequency, left, right in sites:
        if (contig not in AUTOSOMES or type(pos) is not int or pos < 1 or (contig, pos) in positions
                or not 0 < frequency < 1 or type(left) is not int or type(right) is not int
                or left not in (0, 1, 2) or right not in (0, 1, 2)):
            raise ValueError("invalid fingerprint observation")
        positions.add((contig, pos))
        nonref = bool(left or right)
        if not .05 <= frequency <= .95 or (selection == "union" and not nonref):
            continue
        informative += nonref
        discordant += left != right
        markers.append((contig, pos, frequency, left == right))
    count, chromosomes = len(markers), len({m[0] for m in markers})
    same, swap = _identity_scores(sorted(markers), selection) if markers else (0., 0.)
    verdict: Literal["uncovered", "same_donor", "discordant"] = "uncovered"
    # Preserve the native fingerprint breadth floor and the legacy upper
    # discordance limit for intermediate contamination, even with a large likelihood ratio.
    agreement, mass = _emissions(.5, max(_SELF_ERRORS), selection == "union")
    max_rate = 1 - agreement[2] / mass[2]
    if swap >= IDENTITY_LOG_THRESHOLD:
        verdict = "discordant"
    elif (count >= 200 and chromosomes >= 4 and informative - discordant >= 10
          and same >= IDENTITY_LOG_THRESHOLD and discordant <= count * max_rate and discordant * 20 <= informative):
        verdict = "same_donor"
    return PairIdentity(verdict, count, informative, discordant, chromosomes, same, swap, key)
