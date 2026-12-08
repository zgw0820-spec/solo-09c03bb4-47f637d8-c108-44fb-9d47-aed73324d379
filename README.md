# 现场录音分段接收、重录轮次与双声道点播

现场录音的左（L）、右（R）两轨分开上传。服务端用 FastAPI 接收**同规格、定长**的 PCM 片段（段号从 1 起，可乱序），写入 WAL 并 fsync 落盘后才回执。监听发现某段有杂音时，录音师可在网页对**基线两轨已收齐**的段发起重录：每发起一次开一个**重录轮次**，两台录音机凭轮次号各传一路 PCM。网页显示每段的本轮编号与还缺哪一轨。选起始段即可把连续可播片段合成双声道 WAV 点播。断电重启后丢弃半写尾记录、找回全部已确认片段与轮次状态，未配对的单轨可继续补齐。

## 轮次与换音规则

- **基线 = 第 1 轮**：走原收片接口 `POST /sessions/{s}/segments/{L|R}/{seq}`，规则完全不变（按首次上传内容 SHA-1 判重：同内容重送 `200 duplicate`，内容不同 `409`）。
- **重录轮次从 2 起编号**：网页或 `POST /sessions/{s}/rounds/{seq}` 开轮，开轮标记同样 fsync 落 WAL。一轮还没收齐时可以再开一轮，多轮可并存。
- **只收当前轮**：每段只有最大轮次号的轮接收片段。旧轮的迟到片段一律 `409` 拒收；重启后凭 WAL 里的开轮标记回放，旧片迟到照样拒收。从未开过的轮次号上传得 `404`。
- **同轮同轨沿用原规则**：同内容重送 `200 duplicate`，内容冲突 `409`。
- **落盘才回执**：任何片段都是 WAL 追加 + fsync 成功后才返回 `201`。
- **两轨齐备才换音**：选版取该段"最大的两轨齐备轮"。新轮只到一轨时，点播仍播上一版（基线或更早的完整版）；重启后可按原轮次补另一轨，补齐即换新音。两轨均已回执后，重启仍播这轮新音。
- **同段两轨同版**：合成时一段的 L/R 必定取自同一个轮次，响应头 `X-Mix-Segment-Rounds` 逐段标明所用版本。

## 规格与配置

默认：16000 Hz / 16-bit 小端 / 单声道每轨 / 每段 1 秒 = 32000 字节。可用环境变量调整：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SAMPLE_RATE` | 16000 | 采样率（两轨一致） |
| `SEGMENT_SECONDS` | 1 | 每段时长（定长） |
| `DATA_DIR` | ./data（容器内 /data） | 数据目录，每会话一个子目录 |
| `ENABLE_DEBUG_CRASH` | 0（compose 里为 1） | 开启断电复现接口 |

## 启动

```bash
docker compose up -d --build
# 打开 http://localhost:8000
# 网页：选起始段合成播放；对收齐的段"发起重录"；轮次看板每 2 秒刷新本轮编号/缺轨/在播版本
```

不用 Docker 时：`cd app && pip install -r requirements.txt && DATA_DIR=./data python -m uvicorn main:app --port 8000`

## 样音与发送

仓库已备好两路样音 `samples/L/000001..000012.pcm`、`samples/R/...`（L 旋律、R 低四度和声带颤音，各 12 段）。重新生成：`python3 scripts/make_samples.py`。

```bash
# 基线（第 1 轮）顺序全发
python3 scripts/send_segments.py
# 乱序 + 慢发（演示边收边听）
python3 scripts/send_segments.py --session live --shuffle --delay 0.3
# 留一个声道不发（演示缺声道标注）
python3 scripts/send_segments.py --session demo --skip R:7
# 基线幂等重送（200 duplicate）与内容冲突（409）
python3 scripts/send_segments.py --duplicate 3 --conflict 5

# 重录：对第 4 段开一轮并把两路都传到新轮
python3 scripts/send_segments.py --seq 4 --rounds 1
# 只传一路（另一路稍后补；期间点播仍是旧版）
python3 scripts/send_segments.py --seq 4 --round 2 --tracks L
python3 scripts/send_segments.py --seq 4 --round 2 --tracks R
# 一轮没齐又开一轮（开两轮，片段进最新轮）
python3 scripts/send_segments.py --seq 4 --rounds 2
```

## API

| 方法/路径 | 说明 |
|---|---|
| `POST /sessions/{s}/segments/{L\|R}/{seq}` | **原收片接口（基线第 1 轮）**。body 为原始 PCM，须正好 32000 字节。新片 `201`，同内容重送 `200 duplicate`，内容冲突 `409`，长度/段号非法 `422` |
| `POST /sessions/{s}/rounds/{seq}` | 对基线已收齐的段开一个重录轮，返回新轮号（从 2 起）。基线不齐 `409` |
| `POST /sessions/{s}/rounds/{seq}/{rid}/{L\|R}` | 向指定轮上传一路 PCM。`201` / 同内容 `200 duplicate` / 冲突或旧轮迟到 `409` / 轮次不存在 `404` / 轮号 <2 `422` |
| `GET /sessions/{s}/rounds` | 轮次看板：每段本轮编号、本轮已到轨、还缺哪轨、在播版本轮号、各轮明细 |
| `GET /sessions/{s}/mix?start=N` | 从第 N 段起把连续可播片段合成 stereo WAV。响应头 `X-Mix-Start/End-Segment`、`X-Mix-Next-Segment`、`X-Mix-Next-Missing-Channels`、`X-Mix-Segment-Rounds`（逐段版本）。无可播段时 `404` 且同样带缺失声道头 |
| `GET /sessions/{s}/status` | 基线各轨已到段号、连续齐备前缀、全部轮次状态、WAL 恢复统计 |
| `GET /` | 点播 + 发起重录 + 轮次看板网页 |

## 复现步骤一：单轨回执后强制退出，再补齐换音

```bash
docker compose up -d --build
python3 scripts/send_segments.py --session demo --end 3          # 先收齐基线 1–3 段
curl -X POST http://localhost:8000/sessions/demo/rounds/3        # 对第 3 段开重录轮（返回 round 2）
python3 scripts/send_segments.py --session demo --seq 3 --round 2 --tracks L   # 只传 L，已回执
curl -s -D - -o /dev/null "http://localhost:8000/sessions/demo/mix?start=1" \
  | grep X-Mix-Segment-Rounds                                    # 1,1,1 —— 单轨期间仍播基线版
# 模拟断电：WAL 追加半条记录并 fsync 后 os._exit，容器退出后由 restart 策略自动拉起
curl -X POST "http://localhost:8000/debug/crash?session=demo&track=R&seq=9&cut=30"
docker compose logs app | grep recovered                         # 丢弃 30 字节半写尾记录
curl -s http://localhost:8000/sessions/demo/rounds               # 第 3 段本轮仍是 R2，已到 L、还缺 R
python3 scripts/send_segments.py --session demo --seq 3 --round 2 --tracks R   # 重启后补另一轨
curl -s -D - -o /dev/null "http://localhost:8000/sessions/demo/mix?start=1" \
  | grep X-Mix-Segment-Rounds                                    # 1,1,2 —— 两轨齐备，换成新音
# 再重启一次（docker compose restart app）后同样得到 1,1,2：两轨已回执，重启仍播这轮新音
```

## 复现步骤二：未收齐另开一轮，旧轮迟到片段拒收（含重启后）

```bash
python3 scripts/send_segments.py --session rr --end 2            # 基线收齐
curl -X POST http://localhost:8000/sessions/rr/rounds/2          # 开 R2
python3 scripts/send_segments.py --session rr --seq 2 --round 2 --tracks L    # R2 只到 L（没齐）
curl -X POST http://localhost:8000/sessions/rr/rounds/2          # 没齐也能再开一轮 -> R3
python3 scripts/send_segments.py --session rr --seq 2 --round 2 --tracks R    # 409：R2 已成旧轮，迟到拒收
docker compose restart app                                       # 重启
python3 scripts/send_segments.py --session rr --seq 2 --round 2 --tracks R    # 重启后依旧 409
python3 scripts/send_segments.py --session rr --seq 2 --round 3 --tracks LR   # 向当前轮 R3 补齐 -> 201
curl -s -D - -o /dev/null "http://localhost:8000/sessions/rr/mix?start=1" \
  | grep X-Mix-Segment-Rounds                                    # 1,3 —— 第 2 段切到 R3 新版
```

手动断电复现：`python3 scripts/send_segments.py --session demo --delay 0.5` 发送途中 `docker compose kill -s KILL app`，再 `docker compose start app`，效果相同（被 kill 时未 fsync 完成的尾记录被丢弃，已回执的片段与轮次不受影响）。

## 设计要点

- **WAL 即存储**：每会话一个 `wal.log`，记录 = 24 字节头（magic/版本/轨/**轮次**/段号/长度/载荷 CRC32/头 CRC32）+ PCM 载荷。两类记录共用同一套 CRC 框装：PCM 记录（plen=32000）与**开轮标记**（plen=0，无载荷）。`append` 用 `pwrite` 写全后 `fsync` 才返回，回执即持久。内存索引 `段 → 轮 → 轨 → 文件偏移`，合成时 `pread` 直读 WAL，不另存副本。
- **向后兼容**：轮次字段复用旧格式的 2 字节 reserved；旧 WAL 该字段为 0，恢复时归一化为第 1 轮（基线），旧数据文件可直接挂载启动。
- **撕裂尾恢复**：重启时从头校验每条记录（magic、头 CRC、载荷 CRC、长度须为 0 或当前规格），首个校验失败的记录即半写尾，原地 `ftruncate` 丢弃其后全部字节；开轮标记的半写尾同样被丢弃，后续追加从截断点继续。已确认片段与已开轮次全部找回。
- **轮次状态机**：只允许向段的最大轮次号写片；`段 → 轮 → 轨` 索引在恢复时由 PCM 记录与开轮标记重建，所以"旧轮迟到拒收"在重启后依然成立。选版取最大的双轨齐备轮，保证同段两轨同版且单轨不换音。
- **幂等与冲突**：按内容 SHA-1 判重——同轮同轨同号同内容重送直接回 `200 duplicate`（不再写 WAL）；内容不同 `409` 拒收。基线接口与轮次接口规则一致。
- **并发**：接收走线程池 + 一把锁护住"追加+索引"的短临界区；合成/播放用 `pread` 无锁读已确认偏移，收片与收听互不阻塞。
- **合成**：从起始段取最长可播连续段，每段取其在播轮次的 L/R 按帧交织成立体声，内存里拼 WAV 返回；响应头逐段标明版本轮次，并标出下一段缺的声道。

## 测试

```bash
python3 -m unittest discover -s tests -v   # 17 个用例：撕裂头/载荷/开轮标记/CRC 损坏/截断后续写/
                                           # 幂等/冲突/连续段/单轨跨重启补齐/开轮校验/单轨不换音/
                                           # 同段同版/旧轮迟到拒收（含重启）/齐备轮重启换音/多轮并存
```

## 余项

- 单进程单 WAL，未做 WAL 滚动压缩（重送不写 WAL，增长仅来自新段与开轮标记，暂不需要）。
- 会话规格（采样率等）是全局配置；改规格后旧 WAL 记录会因长度不符被当作尾丢弃，需换 `DATA_DIR`。
- 轮次号为 uint16（单段最多 65535 轮）；网页为最小实现（原生 JS），无鉴权；生产部署应放在反向代理之后并关闭 `ENABLE_DEBUG_CRASH`。
