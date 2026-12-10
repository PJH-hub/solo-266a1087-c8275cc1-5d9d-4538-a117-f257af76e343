# BSON 1.1 样本

由 `tools/make_samples.py` 用项目自带 codec 生成；`MANIFEST.json` 记录每个
样本经校验器实际得到的 `code` 与零基 `offset`（服务端返回值与此一致）。
重新生成：`python3 -I tools/make_samples.py`。

## 有效样本

| 文件 | 内容 |
| --- | --- |
| `nested_valid.bson` | 3 篇拼接文档（备份流）。`root-001` 含 4 层子文档、字符串/布尔、`Int32(1234567890)`、`Int64(9000000000)` 与 `Int64(42)` 位宽对照、subtype 0x00/0x04/0x05 二进制、256 字节二进制、中文与 emoji UTF-8；`root-002` 含 subtype 0x80 的 512 字节二进制、负 int32/int64、嵌套文档；`root-003` 为最小文档。 |
| `deep_at_limit.bson` | 顶层 `_id` + 恰好 64 层 `n` 嵌套（等于默认 `MAX_DEPTH=64`），应接受。 |

## 畸形样本（`malformed/`）

| 文件 | 期望 code | offset | 覆盖的拒收类别 |
| --- | --- | --- | --- |
| `empty.bson` | `empty_stream` | 0 | 空流 |
| `bad_type_double.bson` | `unsupported_type` | 4 | 坏类型（0x01 double，不在白名单） |
| `bad_bool_value.bson` | `bad_boolean` | 8 | 坏布尔字节 `0x02` |
| `bad_utf8_string.bson` | `bad_utf8` | 11 | 字符串值非法 UTF-8（`FF FE`） |
| `bad_utf8_key.bson` | `bad_utf8` | 5 | 字段键非法 UTF-8 |
| `missing_terminator.bson` | `missing_terminator` | 4 | 声明长度 5 但缺最后的 `0x00` |
| `duplicate_key.bson` | `duplicate_key` | 25 | 同层重键 `a`（第二次出现的键起点） |
| `missing_id.bson` | `missing_id` | 0 | 顶层无 `_id` |
| `empty_id.bson` | `empty_id` | 13 | `_id` 为空字符串 |
| `bad_id_type.bson` | `bad_id_type` | 4 | `_id` 是 int32 而非字符串 |
| `truncated_value.bson` | `truncated` | 14 | 声明 30 字节、字符串声明 10 字节但流提前结束 |
| `document_too_large.bson` | `document_too_large` | 0 | 长度前缀声明 `MAX_DOC_BYTES+1`，在长度字段处即拒 |
| `bad_length.bson` | `bad_document_length` | 0 | 文档长度 3 < 5 最小值 |
| `too_deep.bson` | `depth_exceeded` | 475 | 65 层嵌套，超过 `MAX_DEPTH=64` |
| `second_doc_bad.bson` | `duplicate_key` | 45 | 流内第二篇畸形；偏移为相对整个流的绝对偏移（第一篇长 31） |

所有畸形样本通过 `POST /api/v1/bson`（带任意 `X-Request-Id`）上传都应得到
4xx JSON，且整批拒收后 `/api/v1/stats` 的 `version/documents/receipts` 不变。

也可以直接从运行中的服务下载：`curl -O http://localhost:8080/samples/nested_valid.bson`
（样本路由仅允许 `[A-Za-z0-9._-]+` 文件名并限制在本目录内）。
