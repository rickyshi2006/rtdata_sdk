# SDK 可信发布配置

## PyPI 与 GitHub 配置

在 PyPI 的 `rtdata` 项目管理页面添加 GitHub Trusted Publisher：

| 字段 | 内容 |
|---|---|
| Owner | `rickyshi2006` |
| Repository name | `rtdata_sdk` |
| Workflow name | `release.yml` |
| Environment name | `pypi` |

工作流只填写文件名，不填写 `.github/workflows/` 路径。
GitHub 的同名环境仅允许 `v*` 标签，不配置人工审批或长期发布凭据。
PyPI 提交配置本身不等于完成真实 OIDC 发布验收。`0.4.6` 已完成可信发布，
GitHub 与 PyPI 两份安装包 SHA256 一致；以后每个版本仍须核对结果。

## 发布顺序与制品一致性

先在原仓 LOCAL main 合并、验证，再同步 GitHub 的同一 main。
更新源码版本及发布说明后，把新的版本标签推送到已验证提交；不移动旧标签。
`.github/workflows/release.yml` 随标签执行以下流程：

1. 校验标签与包版本，运行完整测试，仅构建一次 wheel 和源码包，验证独立安装。
2. 保存构建制品及 `SHA256SUMS`；GitHub 发布任务下载并核对校验和。
3. 创建 GitHub Release；遇到现有同名发布立即失败，不覆盖旧附件。
4. PyPI 发布任务下载同一制品，验证校验和，仅复制 wheel、源码包到上传目录。
5. 使用环境 `pypi` 和 `id-token: write` 获取短期发布身份，不传入 API token。

构建任务只有读取权限；GitHub 发布任务才有内容写权限；PyPI 任务只有 OIDC
写权限，不执行仓库源码，不重新构建，也不把校验文件当安装包上传。
同标签执行串行，不用后一次运行取消前一次正在进行的上传。
`docs/RELEASE-NOTES.md` 只保留当前版本说明，旧版本记录放在 `CHANGELOG.md`；
发布任务只提取标签对应章节，缺少、重复或为空时失败，不把旧版正文一起上传。

## 验证与失败处理

首次可信发布必须使用新的正式版本，不重新上传已发布的 `0.4.5`，也不为配置
验证创建无实际改动的版本。首次验收核对 GitHub 与 PyPI 两份安装包的 SHA256，
并在全新环境从 PyPI 安装验证。

若 PyPI 上传失败，保留该次已验证构建制品和 GitHub 附件，不重新构建同版本
后覆盖。不设置忽略同名文件的开关；先确认是否已经部分发布、核对原文件哈希，
再决定只补齐缺失文件或使用新版本。完整工作流重跑会因同名 GitHub Release
拒绝继续，这是防覆盖措施，不应删除正式发布以绕过。

GitHub Actions 不可用时，可信发布本身不能在本机冒充 GitHub 身份；经授权可
使用完整本地验收的制品和临时、项目限定的 PyPI token 发布，完成后撤销。
真实测试失败不能用本地上传绕过；不为发布改变仓库保护。

客户端安装和使用不需要任何发布凭据：

```bash
python -m pip install --upgrade "rtdata[market-time]"
```

升级后重启既有 Python 进程。发布流程不修改 SDK 数据接口或节点服务。
