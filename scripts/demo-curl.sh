#!/usr/bin/env bash
#
# 手动调用演示：对一个已启动的服务（默认 http://127.0.0.1:18080，
# 即 `npm start` 使用的 config/service.config.json）走一遍完整业务流程。
#
# 用法：
#   终端 1：npm run build && npm start
#   终端 2：bash scripts/demo-curl.sh
#
# 脚本结束时会把本次演示消息被两个订阅全部确认并释放，可重复执行。
# 想看到全自动、带断言、含崩溃重启的验证结果，请运行：npm run verify
set -u

B="${BASE:-http://127.0.0.1:18080}"
PUB_ID="cartography-publisher"
PUB_TOKEN="local-publisher-token"
PREV_TOKEN="local-preview-token"
VAL_TOKEN="local-validator-token"
ADMIN_TOKEN="local-recovery-admin-token"
LAYER="demo-road"

# 从 JSON 响应中取字段（依赖 Node.js，本项目环境必然具备）
jqget() {
  node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{try{let v=JSON.parse(s);for(const k of process.argv[1].split('.')){v=v?.[k];}console.log(v===undefined||v===null?'':v);}catch(e){console.log('');}})" "$1"
}

hr() { echo; echo "------------------------------------------------------------"; echo "  $*"; echo "------------------------------------------------------------"; }

if ! curl -s -o /dev/null --max-time 3 "$B/health"; then
  echo "无法连接服务 $B，请先在另一个终端执行：npm run build && npm start"
  exit 1
fi

hr "0. 健康检查 /health"
curl -s "$B/health" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('容量:',JSON.stringify(j.capacity),' 订阅:',j.subscribers.map(x=>x.id).join(', '),' 凭据TTL:',j.credentialTtlMs+'ms')})"

hr "1. 发布端并发/顺序提交两条 $LAYER 图层变更"
R1=$(curl -s -X POST "$B/v1/publish" -H 'Content-Type: application/json' \
  -H "X-Publisher-Id: $PUB_ID" -H "X-Publisher-Token: $PUB_TOKEN" \
  -d "{\"layer\":\"$LAYER\",\"payload\":{\"tile\":\"demo-001\",\"action\":\"upsert\"}}")
R2=$(curl -s -X POST "$B/v1/publish" -H 'Content-Type: application/json' \
  -H "X-Publisher-Id: $PUB_ID" -H "X-Publisher-Token: $PUB_TOKEN" \
  -d "{\"layer\":\"$LAYER\",\"payload\":{\"tile\":\"demo-002\",\"action\":\"delete\"}}")
echo "  发布1: id=$(echo "$R1" | jqget message.id) layerSeq=$(echo "$R1" | jqget message.layerSeq)"
echo "  发布2: id=$(echo "$R2" | jqget message.id) layerSeq=$(echo "$R2" | jqget message.layerSeq)"

hr "2. 预览程序(preview) 领取 $LAYER 第 1 条并确认"
C=$(curl -s -X POST "$B/v1/subscriptions/preview/claim" -H 'Content-Type: application/json' \
  -H "X-Subscriber-Token: $PREV_TOKEN" -d "{\"layer\":\"$LAYER\"}")
echo "  领到: $(echo "$C" | jqget message.payload.tile)  凭据: $(echo "$C" | jqget credential | cut -c1-16)...  领取时恢复版本: $(echo "$C" | jqget recoveryVersionAtClaim)"
CRED=$(echo "$C" | jqget credential)
curl -s -X POST "$B/v1/ack" -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: preview' -H "X-Subscriber-Token: $PREV_TOKEN" \
  -d "{\"credential\":\"$CRED\"}" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('  preview 确认结果: released='+j.released+' capacityUsed='+j.capacityUsed+'（validator 尚未确认，容量不释放）')})"

hr "3. preview 确认上一条后才能领下一条：领取并确认第 2 条"
C=$(curl -s -X POST "$B/v1/subscriptions/preview/claim" -H 'Content-Type: application/json' \
  -H "X-Subscriber-Token: $PREV_TOKEN" -d "{\"layer\":\"$LAYER\"}")
echo "  领到: $(echo "$C" | jqget message.payload.tile)"
CRED=$(echo "$C" | jqget credential)
curl -s -X POST "$B/v1/ack" -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: preview' -H "X-Subscriber-Token: $PREV_TOKEN" \
  -d "{\"credential\":\"$CRED\"}" >/dev/null
echo "  preview 两条均已确认"

hr "4. 校验程序(validator) 独立领取第 1 条；期间资源程序上报恢复 v1"
C=$(curl -s -X POST "$B/v1/subscriptions/validator/claim" -H 'Content-Type: application/json' \
  -H "X-Subscriber-Token: $VAL_TOKEN" -d "{\"layer\":\"$LAYER\"}")
echo "  validator 领到: $(echo "$C" | jqget message.payload.tile)  领取时恢复版本: $(echo "$C" | jqget recoveryVersionAtClaim)"
VCRED1=$(echo "$C" | jqget credential)
echo "  资源管理程序上报 $LAYER 恢复通知 version=1:"
curl -s -X POST "$B/v1/layers/$LAYER/recovery" -H 'Content-Type: application/json' \
  -H "X-Admin-Token: $ADMIN_TOKEN" -d '{"version":1}' | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('   -> advanced='+j.advanced+' currentVersion='+j.currentVersion)})"

hr "5. validator 交还第 1 条并暂挂图层（基准取领取时版本 0；交还时当前已是 v1 -> 可立即重领）"
curl -s -X POST "$B/v1/return" -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: validator' -H "X-Subscriber-Token: $VAL_TOKEN" \
  -d "{\"credential\":\"$VCRED1\"}" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);const x=j.suspension;console.log('  暂挂状态:',JSON.stringify(x))})"
C=$(curl -s -X POST "$B/v1/subscriptions/validator/claim" -H 'Content-Type: application/json' \
  -H "X-Subscriber-Token: $VAL_TOKEN" -d "{\"layer\":\"$LAYER\"}")
echo "  立即重领: $(echo "$C" | jqget message.payload.tile)（同一条消息），新快照版本=$(echo "$C" | jqget recoveryVersionAtClaim)"
curl -s -X POST "$B/v1/ack" -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: validator' -H "X-Subscriber-Token: $VAL_TOKEN" \
  -d "{\"credential\":\"$(echo "$C" | jqget credential)\"}" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('  validator 确认第1条: released='+j.released+'（双方确认完毕，消息删除、容量释放） used='+j.capacityUsed)})"

hr "6. validator 领第 2 条并交还暂挂（领取时已见 v1 -> 基准 1，当前 1，暂挂生效）"
C=$(curl -s -X POST "$B/v1/subscriptions/validator/claim" -H 'Content-Type: application/json' \
  -H "X-Subscriber-Token: $VAL_TOKEN" -d "{\"layer\":\"$LAYER\"}")
VCRED2=$(echo "$C" | jqget credential)
echo "  领到: $(echo "$C" | jqget message.payload.tile)，快照版本=$(echo "$C" | jqget recoveryVersionAtClaim)"
curl -s -X POST "$B/v1/return" -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: validator' -H "X-Subscriber-Token: $VAL_TOKEN" \
  -d "{\"credential\":\"$VCRED2\"}" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('  交还暂挂:',JSON.stringify(j.suspension))})"
echo "  暂挂期间再次领取（应返回 409 LAYER_SUSPENDED）:"
curl -s -w '\n  -> HTTP %{http_code}\n' -X POST "$B/v1/subscriptions/validator/claim" -H 'Content-Type: application/json' \
  -H "X-Subscriber-Token: $VAL_TOKEN" -d "{\"layer\":\"$LAYER\"}"
echo "  重复的旧通知 v1 不能解除暂挂:"
curl -s -X POST "$B/v1/layers/$LAYER/recovery" -H 'Content-Type: application/json' \
  -H "X-Admin-Token: $ADMIN_TOKEN" -d '{"version":1}' | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('   -> advanced='+j.advanced+' currentVersion='+j.currentVersion)})"
echo "  更高版本 v2 到达，解除暂挂:"
curl -s -X POST "$B/v1/layers/$LAYER/recovery" -H 'Content-Type: application/json' \
  -H "X-Admin-Token: $ADMIN_TOKEN" -d '{"version":2}' | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('   -> advanced='+j.advanced+' lifted='+JSON.stringify(j.lifted))})"
C=$(curl -s -X POST "$B/v1/subscriptions/validator/claim" -H 'Content-Type: application/json' \
  -H "X-Subscriber-Token: $VAL_TOKEN" -d "{\"layer\":\"$LAYER\"}")
echo "  解除后重领: $(echo "$C" | jqget message.payload.tile)，快照版本=$(echo "$C" | jqget recoveryVersionAtClaim)"
curl -s -X POST "$B/v1/ack" -H 'Content-Type: application/json' \
  -H 'X-Subscriber-Id: validator' -H "X-Subscriber-Token: $VAL_TOKEN" \
  -d "{\"credential\":\"$(echo "$C" | jqget credential)\"}" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('  validator 确认第2条: released='+j.released+' used='+j.capacityUsed)})"

hr "7. 64 位大恢复版本：精确接收、相邻大版本可区分（字符串表示）"
echo "  上报 version=9007199254740992（2^53，超出 JS Number 精确范围）:"
curl -s -X POST "$B/v1/layers/$LAYER/recovery" -H 'Content-Type: application/json' \
  -H "X-Admin-Token: $ADMIN_TOKEN" -d '{"version":9007199254740992}' | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('   -> advanced='+j.advanced+' currentVersion='+JSON.stringify(j.currentVersion)+'（精确十进制字符串）')})"
echo "  上报相邻大版本 9007199254740993（旧实现会把它舍入成同一个）:"
curl -s -X POST "$B/v1/layers/$LAYER/recovery" -H 'Content-Type: application/json' \
  -H "X-Admin-Token: $ADMIN_TOKEN" -d '{"version":9007199254740993}' | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('   -> advanced='+j.advanced+' currentVersion='+JSON.stringify(j.currentVersion)+'（相邻大版本被区分，水位推进）')})"
echo "  越界值 18446744073709551616（2^64）应返回 400:"
curl -s -w '\n  -> HTTP %{http_code}\n' -X POST "$B/v1/layers/$LAYER/recovery" -H 'Content-Type: application/json' \
  -H "X-Admin-Token: $ADMIN_TOKEN" -d '{"version":18446744073709551616}'

hr "8. 最终容量"
curl -s "$B/health" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const j=JSON.parse(s);console.log('  capacity used='+j.capacity.used+' / limit='+j.capacity.limit+'（演示消息已全部释放）')})"
echo
echo "演示完成。完整断言式验证（并发/过期重投/暂挂版本/SIGKILL 重启等）请运行: npm run verify"
