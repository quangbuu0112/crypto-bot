"""
Regression tests for Pure Paper Mode Telegram /reconcile & /resume isolation
and CCXT 4.5.x Binance Futures demo trading / open-order option compatibility.
"""

import json
import os
import tempfile
import unittest
from unittest.mock import patch

import config
from exchange_reconciliation import (
    ExchangeLiveState,
    GlobalTradingState,
    KillSwitchTrigger,
    Severity,
    kill_switch,
)
import multi_exchange_trader
import telegram_commander


class TestPaperModeTelegramIsolation(unittest.TestCase):
    """Ensure Pure Paper Mode /reconcile and /resume validate local state without touching exchange APIs."""

    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self._orig_state = kill_switch.state
        self._orig_triggers = list(kill_switch.triggers)
        self._orig_use_testnet = config.USE_TESTNET
        self._orig_enable_live = config.ENABLE_LIVE_TRADING
        kill_switch.resume_trading("Reset before paper mode isolation test")

    def tearDown(self):
        kill_switch.state = self._orig_state
        kill_switch.triggers = self._orig_triggers
        kill_switch._persist_state()
        config.USE_TESTNET = self._orig_use_testnet
        config.ENABLE_LIVE_TRADING = self._orig_enable_live
        self._tmpdir.cleanup()

    def test_01_pure_paper_reconcile_skips_exchange_fetch_and_passes(self):
        trades_path = os.path.join(self._tmpdir.name, "paper_trades.json")
        with open(trades_path, "w", encoding="utf-8") as f:
            json.dump([{"id": "T1", "status": "OPEN"}], f)

        sent = []
        with patch.object(config, "USE_TESTNET", False), \
             patch.object(config, "ENABLE_LIVE_TRADING", False), \
             patch("paper_trader.get_current_trades_file", return_value=trades_path), \
             patch("exchange_reconciliation.fetch_live_exchange_state") as mock_fetch, \
             patch("telegram_commander.reply_telegram", side_effect=lambda cid, msg: sent.append(msg)):
            telegram_commander.handle_reconcile_command(chat_id="12345")

        mock_fetch.assert_not_called()
        self.assertTrue(any("PURE PAPER MODE" in m and "PASS" in m for m in sent))
        self.assertEqual(kill_switch.state, GlobalTradingState.RUNNING)

    def test_02_pure_paper_reconcile_fails_closed_on_corrupted_state(self):
        trades_path = os.path.join(self._tmpdir.name, "paper_trades.json")
        with open(trades_path, "w", encoding="utf-8") as f:
            f.write("{corrupted_json")

        sent = []
        with patch.object(config, "USE_TESTNET", False), \
             patch.object(config, "ENABLE_LIVE_TRADING", False), \
             patch("paper_trader.get_current_trades_file", return_value=trades_path), \
             patch("exchange_reconciliation.fetch_live_exchange_state") as mock_fetch, \
             patch("telegram_commander.reply_telegram", side_effect=lambda cid, msg: sent.append(msg)):
            telegram_commander.handle_reconcile_command(chat_id="12345")

        mock_fetch.assert_not_called()
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        self.assertFalse(kill_switch.is_trading_allowed())
        self.assertTrue(any("RECONCILIATION: UNVERIFIED" in m and "BLOCKED" in m for m in sent))

    def test_03_pure_paper_resume_allows_healthy_and_blocks_corrupted_state(self):
        trades_path = os.path.join(self._tmpdir.name, "paper_trades.json")
        with open(trades_path, "w", encoding="utf-8") as f:
            json.dump([], f)

        kill_switch.trigger(KillSwitchTrigger.MANUAL_HALT, Severity.HIGH, "Manual halt")
        self.assertEqual(kill_switch.state, GlobalTradingState.TRADING_HALTED)

        sent_ok = []
        with patch.object(config, "USE_TESTNET", False), \
             patch.object(config, "ENABLE_LIVE_TRADING", False), \
             patch("paper_trader.get_current_trades_file", return_value=trades_path), \
             patch("exchange_reconciliation.fetch_live_exchange_state") as mock_fetch, \
             patch("telegram_commander.reply_telegram", side_effect=lambda cid, msg: sent_ok.append(msg)):
            telegram_commander.handle_resume_command(chat_id="12345")

        mock_fetch.assert_not_called()
        self.assertEqual(kill_switch.state, GlobalTradingState.RUNNING)
        self.assertTrue(any("PURE PAPER MODE" in m and "RUNNING" in m for m in sent_ok))

        # Corrupted local file must block resume
        with open(trades_path, "w", encoding="utf-8") as f:
            f.write("not-json-at-all")
        kill_switch.trigger(KillSwitchTrigger.MANUAL_HALT, Severity.HIGH, "Manual halt 2")
        sent_fail = []
        with patch.object(config, "USE_TESTNET", False), \
             patch.object(config, "ENABLE_LIVE_TRADING", False), \
             patch("paper_trader.get_current_trades_file", return_value=trades_path), \
             patch("telegram_commander.reply_telegram", side_effect=lambda cid, msg: sent_fail.append(msg)):
            telegram_commander.handle_resume_command(chat_id="12345")

        self.assertEqual(kill_switch.state, GlobalTradingState.TRADING_HALTED)
        self.assertTrue(any("CHƯA THỂ KHÔI PHỤC" in m for m in sent_fail))

    def test_04_testnet_reconcile_still_fetches_live_state_and_reports_unverified(self):
        trades_path = os.path.join(self._tmpdir.name, "paper_trades.json")
        with open(trades_path, "w", encoding="utf-8") as f:
            json.dump([], f)

        unverified = ExchangeLiveState(
            pos_map={},
            ord_map={},
            is_verified=False,
            unverified_reasons=["Simulated testnet fetch error"],
        )
        sent = []
        with patch.object(config, "USE_TESTNET", True), \
             patch.object(config, "ENABLE_LIVE_TRADING", False), \
             patch("paper_trader.get_current_trades_file", return_value=trades_path), \
             patch("exchange_reconciliation.fetch_live_exchange_state", return_value=unverified) as mock_fetch, \
             patch("telegram_commander.reply_telegram", side_effect=lambda cid, msg: sent.append(msg)):
            telegram_commander.handle_reconcile_command(chat_id="12345")

        mock_fetch.assert_called_once()
        self.assertTrue(any("RECONCILIATION: UNVERIFIED" in m and "BLOCKED" in m for m in sent))


class TestCCXTBinanceFuturesDemoCompatibility(unittest.TestCase):
    """Ensure CCXT 4.5.x Binance Futures uses demo trading instead of deprecated sandbox mode."""

    def setUp(self):
        self._orig_clients = dict(multi_exchange_trader._cached_clients)
        multi_exchange_trader._cached_clients.clear()

    def tearDown(self):
        multi_exchange_trader._cached_clients.clear()
        multi_exchange_trader._cached_clients.update(self._orig_clients)

    def test_05_real_ccxt_binance_futures_uses_demo_trading_and_suppresses_warn(self):
        client = multi_exchange_trader.get_exchange_client(
            "binance", environment="testnet", market_type="futures", account_id="compat_fut"
        )
        fapi_url = (client.urls.get("api") or {}).get("fapiPrivate", "")
        self.assertIn("demo-fapi.binance.com", fapi_url)
        self.assertNotIn("testnet.binancefuture.com", fapi_url)
        self.assertNotIn("https://fapi.binance.com", fapi_url)
        self.assertFalse(getattr(client, "isSandboxModeEnabled", False))
        self.assertTrue(client.options.get("enableDemoTrading", False))
        self.assertIs(client.options["fetchOpenOrders"]["warnWithoutSymbol"], False)
        self.assertIs(client.options["warnOnFetchOpenOrdersWithoutSymbol"], False)

    def test_06_real_ccxt_binance_spot_uses_sandbox_and_never_live_urls(self):
        client = multi_exchange_trader.get_exchange_client(
            "binance", environment="testnet", market_type="spot", account_id="compat_spot"
        )
        spot_url = (client.urls.get("api") or {}).get("private", "")
        self.assertTrue(getattr(client, "isSandboxModeEnabled", False))
        self.assertIn("testnet.binance.vision", spot_url)
        self.assertNotIn("https://api.binance.com", spot_url)


if __name__ == "__main__":
    unittest.main()
