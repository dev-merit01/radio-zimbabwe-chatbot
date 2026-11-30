"use strict";
const { spawnSync } = require("node:child_process");

const args = ["build", "--bundles", "nsis", ...process.argv.slice(2)];
const publicKey = process.env.AIRVOTE_UPDATER_PUBLIC_KEY?.trim();
if (publicKey) {
  // The bundler and the installed updater must use the same public key.
  args.push("--config", JSON.stringify({ plugins: { updater: { pubkey: publicKey } } }));
}

const result = spawnSync(process.execPath, [require.resolve("@tauri-apps/cli/tauri.js"), ...args], {
  stdio: "inherit",
});
if (result.error) throw result.error;
process.exitCode = result.status ?? 1;
