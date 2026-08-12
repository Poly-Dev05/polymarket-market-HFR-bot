/**
 * PM2 ecosystem for the Polymarket bot (market_maker.py).
 *
 * Requires: cwd = src/ so `config`, `service`, `client` imports work.
 * python-dotenv walks up from cwd to find `.env` at the repo root.
 *
 * Usage (run from the project root so the config file is found):
 *   mkdir -p logs
 *   pm2 start ecosystem.config.cjs --only crypto-analytics   # analytics watcher
 *   pm2 start ecosystem.config.cjs --only arb-predict        # paper bot + prediction model
 *   pm2 logs arb-predict
 *
 * Logs: ./logs/<app>-out.log and ./logs/<app>-error.log
 */
const path = require("path");

const projectRoot = path.resolve(__dirname);
const srcRoot = path.join(projectRoot, "src");
const botScript = path.join(srcRoot, "script", "market_maker_arb.py");
const analyticsScript = path.join(srcRoot, "script", "crypto_analytics.py");
const predictBotScript = path.join(srcRoot, "script", "arb_bot_paper_predict.py");
// Use the project venv interpreter so requests/websocket-client are available.
const venvPython = path.join(projectRoot, "venv", "bin", "python");

module.exports = {
  apps: [
    {
      name: "polymarket-market-maker-paper",
      script: botScript,
      cwd: srcRoot,
      interpreter: "python3",
      interpreter_args: "-u",
      instances: 1,
      autorestart: true,
      watch: false,
      max_restarts: 10,
      min_uptime: "10s",
      // Default: paper mode (matches market_maker.py PAPER_TRADING)
      env: {
        PAPER_TRADING: "1",
      },
      env_live: {
        PAPER_TRADING: "0",
      },
      error_file: path.join(projectRoot, "logs", "pm-scalp-error.log"),
      out_file: path.join(projectRoot, "logs", "pm-scalp-out.log"),
      merge_logs: true,
      time: true,
    },
    {
      // Real-time Coinbase analytics + per-market UP/DOWN prediction logging.
      //   pm2 start ecosystem.config.cjs --only crypto-analytics
      name: "crypto-analytics",
      script: analyticsScript,
      args: "--watch --no-clear --refresh 5",
      cwd: srcRoot,
      interpreter: venvPython,
      interpreter_args: "-u",
      instances: 1,
      autorestart: true,
      watch: false,
      max_restarts: 20,
      min_uptime: "15s",
      error_file: path.join(projectRoot, "logs", "crypto-analytics-error.log"),
      out_file: path.join(projectRoot, "logs", "crypto-analytics-out.log"),
      merge_logs: true,
      time: true,
    },
    {
      // Paper arb bot WITH the integrated prediction model (logs token +
      // score + confidence each market, then the real chainlink result).
      //   pm2 start ecosystem.config.cjs --only arb-predict
      name: "arb-predict",
      script: predictBotScript,
      cwd: srcRoot,
      interpreter: venvPython,
      interpreter_args: "-u",
      instances: 1,
      autorestart: true,
      watch: false,
      max_restarts: 20,
      min_uptime: "15s",
      error_file: path.join(projectRoot, "logs", "arb-predict-error.log"),
      out_file: path.join(projectRoot, "logs", "arb-predict-out.log"),
      merge_logs: true,
      time: true,
    },
  ],
};
