from decimal import Decimal, InvalidOperation
import math
from typing import Union

CURRENCY_EXPONENTS: dict[str, int] = {
    "USD": 2,
    "EUR": 2,
    "GBP": 2,
    "CAD": 2,
    "CHF": 2,
    "AUD": 2,
    "SGD": 2,
    "JPY": 0,
}

AmountInput = Union[str, int, float, Decimal]


class MoneyValidationError(ValueError):
    """Raised when a currency or monetary amount is invalid."""


def normalize_currency(currency: str) -> str:
    if not isinstance(currency, str):
        raise MoneyValidationError("currency must be a string")
    code = currency.strip().upper()
    if code not in CURRENCY_EXPONENTS:
        raise MoneyValidationError(f"unsupported currency: {currency!r}")
    return code


def parse_amount_minor(raw_amount: AmountInput, currency: str) -> int:
    """Parse an exact positive monetary amount into integer minor units."""
    code = normalize_currency(currency)
    exponent = CURRENCY_EXPONENTS[code]

    if isinstance(raw_amount, bool) or raw_amount is None:
        raise MoneyValidationError("amount must be a positive decimal number")

    if isinstance(raw_amount, float):
        if not math.isfinite(raw_amount):
            raise MoneyValidationError("amount must be finite")
        text = str(raw_amount)
    elif isinstance(raw_amount, int):
        text = str(raw_amount)
    elif isinstance(raw_amount, Decimal):
        if not raw_amount.is_finite():
            raise MoneyValidationError("amount must be finite")
        text = str(raw_amount)
    elif isinstance(raw_amount, str):
        text = raw_amount.strip()
        if not text:
            raise MoneyValidationError("amount cannot be empty")
    else:
        raise MoneyValidationError("amount must be a numeric or decimal string")

    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        raise MoneyValidationError(f"invalid decimal amount: {raw_amount!r}") from exc

    if not dec.is_finite():
        raise MoneyValidationError("amount must be finite")
    if dec <= 0:
        raise MoneyValidationError("amount must be strictly positive")

    dec_exp = dec.as_tuple().exponent
    if not isinstance(dec_exp, int):
        raise MoneyValidationError("invalid decimal exponent")
    if -dec_exp > exponent:
        raise MoneyValidationError(
            f"amount {text!r} has more than {exponent} decimal places for {code}"
        )

    scale = Decimal(10) ** exponent
    minor_dec = dec * scale
    if minor_dec != minor_dec.to_integral_value():
        raise MoneyValidationError("amount cannot have fractional minor units")

    return int(minor_dec)


def format_minor(amount_minor: int, currency: str) -> str:
    """Format integer minor units as an exact fixed-scale decimal string."""
    code = normalize_currency(currency)
    exponent = CURRENCY_EXPONENTS[code]
    if exponent == 0:
        return str(amount_minor)
    sign = "-" if amount_minor < 0 else ""
    abs_val = abs(amount_minor)
    factor = 10**exponent
    whole, frac = divmod(abs_val, factor)
    return f"{sign}{whole}.{frac:0{exponent}d}"
