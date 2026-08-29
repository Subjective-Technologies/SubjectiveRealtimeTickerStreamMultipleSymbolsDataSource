import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from subjective_abstract_data_source_package import SubjectiveDataSource

from trading_contracts.plugin_support import (
    TICKER_OUTPUT_SCHEMA,
    empty_ticker,
    icon_for,
    symbols_from,
    ticker_stream,
)


class SubjectiveRealtimeTickerStreamMultipleSymbolsDataSource(SubjectiveDataSource):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.symbols = symbols_from(self._connection.get("symbols"))

    @classmethod
    def connection_schema(cls):
        return {"symbols": {"type": "textarea", "label": "Symbols", "required": True}}

    @classmethod
    def request_schema(cls):
        return {"symbols": {"type": "array", "label": "Symbols"}, "events": {"type": "array", "label": "Injected Events"}}

    @classmethod
    def output_schema(cls):
        return TICKER_OUTPUT_SCHEMA

    @classmethod
    def icon(cls):
        return icon_for(__file__)

    def supports_streaming(self):
        return True

    def stream(self, request):
        yield from ticker_stream(request or {}, {**self._connection, "symbols": self.symbols}, "multiple")

    def run(self, request):
        request = request or {}
        symbols = symbols_from(request.get("symbols") or self.symbols)
        if not symbols:
            return empty_ticker("symbols are required")
        try:
            event = next(ticker_stream(request, {**self._connection, "symbols": symbols}, "multiple"))
            if event.get("error"):
                return empty_ticker(event["error"])
            return {**event, "error": ""}
        except StopIteration:
            return empty_ticker()
