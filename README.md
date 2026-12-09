# 全球宏观金融每日监控台（零成本在线部署版）

本仓库整合了两份宏观研究与数据治理规格书，通过 **GitHub Pages（静态托管）+ GitHub Actions（每日定时采集）** 实现零服务器成本、每日自动更新的在线监控网站。

## 3 分钟免费上线步骤

1. 在 GitHub 新建仓库，上传本压缩包全部文件。
2. 前往 [FRED 官网](https://fred.stlouisfed.org/docs/api/api_key.html) 免费申请 `FRED_API_KEY`。
3. 在仓库 `Settings -> Secrets and variables -> Actions` 中添加 Secret：`FRED_API_KEY`。
4. 在 `Settings -> Pages` 中将 Source 设为 `Deploy from a branch`（`main` 分支 `/root` 目录）。
5. 前往 `Actions -> Daily Macro Snapshot Update` 点击 `Run workflow` 即可首次拉取并上线；此后每个交易日美股收盘后自动更新 `data/latest_snapshot.json`。
