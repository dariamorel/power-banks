"""Only explicit, known refusal reasons allow another debit attempt."""


def failure_category(reason):
    if reason == "INSUFFICIENT_FUNDS":
        return "insufficient_funds"
    if reason in {"TEMPORARY_ERROR", "PROCESSING_ERROR", "PAYMENT_PROVIDER_UNAVAILABLE"}:
        return "temporary"
    return "permanent"
