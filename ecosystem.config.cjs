/**
 * PM2 ecosystem for the Polymarket bot (market_maker.py).
 *
 * Requires: cwd = src/ so `config`, `service`, `client` imports work.
 * python-dotenv walks up from cwd to find `.env` at the repo root.
 *
 * Usage:
 *   mkdir -p logs
 *   pm2 start ecosystem.config.cjs
 *   pm2 start ecosystem.config.cjs --only pm-scalp
 *   pm2 start ecosystem.config.cjs --only pm-scalp --env live   # PAPER_TRADING=0
 *
 * Logs: ./logs/pm-scalp-*.log
 */
const path = require("path");

const projectRoot = path.resolve(__dirname);
const srcRoot = path.join(projectRoot, "src");
const botScript = path.join(srcRoot, "script", "market_maker_arb.py");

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
  ],
};
