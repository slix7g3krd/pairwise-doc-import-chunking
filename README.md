# pairwise-doc-import-chunking

## 领域

应用开发

## 主题

大文档分片导入与会话草稿

## 说明

切片按序号重组、进度按去重计数、会话按草稿恢复。

## 目录

- `web/__init__.py`
- `web/docimport.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_docimport.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
