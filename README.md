# dagwrangler

`dagwrangler` 致力于弥合**交互式 Notebook 探索**与**可评审数据工程**之间的鸿沟。

它不会把转换逻辑藏在黑盒 UI 状态里，也不依赖分析师肉眼排查静默数据 Bug，而是将每一步多表 Join、Pivot 与数据清洗都转化为可审计、可复现的 DAG 节点——在下游数据被污染之前主动暴露**行膨胀率、孤立键、重复键聚合、列名冲突**等风险——并最终编译为干净、可读、可直接提交 Git 评审的纯 pandas 代码。

## 核心设计方向

- **运行形态**：基于 `anywidget` + React/TypeScript（`@xyflow/react`）的 Notebook 嵌入式组件，适配 Jupyter / VS Code / Colab。
- **单一事实来源与可评审产物**：声明式 Pipeline 规范（YAML / JSON）+ 编译生成干净的纯 pandas `.py` 代码，两者均可提交 Git 并在 PR 中评审。
- **分级审计门禁与显式签字**：针对静默数据风险提供 `Pass` / `Warn` / `Fail` 分级门禁；存在告警的步骤需修复或记录原因签字确认后才标记为已验证，并可选生成运行时断言代码。
- **算子范围规划**：数据源加载、Join（merge）、Pivot / Unpivot（melt）、Filter / Select / GroupBy、字段计算、类型转换、缺失值处理、正则清洗、窗口函数。

## 仓库结构

```text
dagwrangler/
├── .agents/
│   └── environment.json      # 仓库级自动化环境初始化配置
├── .github/
│   └── workflows/
│       └── ci.yml            # 前后端构建、类型检查、Lint 与测试流水线
├── examples/                 # 示例 Pipeline 与 Notebook（占位）
├── frontend/                 # anywidget React + TypeScript + Vite + @xyflow/react 前端
│   ├── src/
│   │   ├── types/            # anywidget 模型类型定义
│   │   ├── App.tsx           # DAG 画布与审计状态壳组件
│   │   ├── index.tsx         # anywidget ESM 入口
│   │   ├── dev.tsx           # 本地 Vite 开发预览入口
│   │   └── App.test.tsx      # 前端冒烟测试
│   ├── package.json
│   ├── tsconfig.json
│   └── vite.config.ts
├── src/
│   └── dagwrangler/
│       ├── spec/             # 声明式 YAML/JSON Pipeline 规范模型
│       ├── engine/           # DAG 执行引擎与算子注册表
│       ├── audit/            # 分级审计门禁与签字确认模型
│       ├── compiler/         # 可读 pandas 代码编译器
│       ├── widget/           # anywidget Python 绑定
│       └── static/           # Vite 构建输出（widget.js / widget.css，已 gitignore）
├── tests/
│   └── test_smoke.py         # Python 包与构建产物冒烟测试
└── pyproject.toml
```

## 本地开发与验证

### 环境准备

需要 Python 3.12+、[`uv`](https://docs.astral.sh/uv/)、Node.js 22+ 与 [`pnpm`](https://pnpm.io/)。

```bash
# 安装 Python 依赖（含开发依赖）
uv sync

# 安装前端依赖
pnpm --dir frontend install

# 构建 anywidget 前端静态产物到 src/dagwrangler/static/
pnpm --dir frontend build
```

### 常用检查与测试命令

```bash
# 前端类型检查、测试与构建
pnpm --dir frontend typecheck
pnpm --dir frontend test
pnpm --dir frontend build

# Python Lint、格式检查、严格类型检查与测试（需先构建前端产物）
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests
uv run pytest -v
```

### 前端独立预览

```bash
pnpm --dir frontend dev
```

## License

[MIT](./LICENSE)
