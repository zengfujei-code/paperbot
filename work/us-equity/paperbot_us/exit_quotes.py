"""Read fresh two-sided IEX quotes for existing paper positions."""

from .alpaca import DATA, ProviderError, _symbols
from .data import finite_number, utc_time
from .risk import Quote


def read_exit_quotes(client, symbols):
    symbols = _symbols(symbols)
    if (len(symbols) + 99) // 100 > client.max_pages:
        raise ProviderError('pagination_budget_exceeded')
    quotes = {}
    for offset in range(0, len(symbols), 100):
        batch = symbols[offset:offset + 100]
        response = client._get(DATA, '/v2/stocks/snapshots',
                               {'symbols': ','.join(batch), 'feed': 'iex', 'currency': 'USD'})
        if (not isinstance(response, dict) or not set(response).issubset(batch)
                or any(not isinstance(row, dict) for row in response.values())):
            raise ProviderError('invalid_snapshots')
        received = utc_time(client._clock())
        for symbol in batch:
            try:
                row = response[symbol]['latestQuote']
                quote = Quote(symbol, finite_number(row['bp'], positive=True),
                              finite_number(row['ap'], positive=True), row['t'], received)
                if 0 <= (received - quote.as_of).total_seconds() <= 30:
                    quotes[symbol] = quote
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
    return quotes
