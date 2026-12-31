/**
 * ============================================================================
 * 「当てろ！競馬王」オンライン対戦用 WebSocketサーバー (server.js)
 * ============================================================================
 * クライアント(index.html)の OnlineEngine と完全に連動し、
 * ルーム管理・参加照会・状態同期・切断通知・ハートビート(PING/PONG)を行います。
 * ============================================================================
 */

const http = require("http");
const WebSocket = require("ws");

// Render.com 等の環境変数 PORT を使用（ローカル実行時は 3000）
const PORT = process.env.PORT || 3000;

// ルーム情報をメモリ上で管理 (roomCode -> { roomData, clients: Map<playerId, ws> })
const rooms = new Map();

// HTTPサーバー作成（Renderのヘルスチェックやスリープ解除リクエストに対応）
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Keiba King WebSocket Server is running!\n");
});

// WebSocketサーバーをHTTPサーバーにアタッチ
const wss = new WebSocket.Server({ server });

/**
 * 指定クライアントへ安全にJSONメッセージを送信
 */
function sendJson(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

/**
 * ルーム内の全クライアントへブロードキャスト（送信者本人を除くことも可能）
 */
function broadcastToRoom(roomCode, data, excludePlayerId = null) {
  const roomEntry = rooms.get(roomCode);
  if (!roomEntry) return;

  roomEntry.clients.forEach((clientWs, pid) => {
    if (excludePlayerId && pid === excludePlayerId) return;
    sendJson(clientWs, data);
  });
}

wss.on("connection", (ws) => {
  // この接続に紐づくプレイヤーIDとルーム番号を保持
  ws.playerId = null;
  ws.roomCode = null;
  ws.isAlive = true;

  ws.on("message", (rawMessage) => {
    let msg;
    try {
      msg = JSON.parse(rawMessage.toString());
    } catch (e) {
      console.warn("不正なJSONメッセージを受信:", e);
      return;
    }

    const { type, payload, roomCode, senderId } = msg;
    if (senderId) {
      ws.playerId = senderId;
    }

    switch (type) {
      // ----------------------------------------------------------------------
      // 1. ハートビート応答
      // ----------------------------------------------------------------------
      case "PING":
        ws.isAlive = true;
        sendJson(ws, { type: "PONG", timestamp: Date.now() });
        break;

      // ----------------------------------------------------------------------
      // 2. ルーム新規作成（ホストからの登録）
      // ----------------------------------------------------------------------
      case "CREATE_ROOM": {
        const roomData = payload && payload.room;
        if (!roomData || !roomData.code) return;

        const code = roomData.code;
        ws.roomCode = code;
        ws.playerId = roomData.hostId;

        let roomEntry = rooms.get(code);
        if (!roomEntry) {
          roomEntry = {
            roomData,
            clients: new Map()
          };
          rooms.set(code, roomEntry);
        } else {
          roomEntry.roomData = roomData;
        }

        roomEntry.clients.set(ws.playerId, ws);
        console.log(`[ROOM CREATED] ルーム作成/再登録: ${code} (ホスト: ${ws.playerId})`);

        sendJson(ws, {
          type: "ROOM_CREATED",
          roomCode: code,
          payload: { room: roomData }
        });
        break;
      }

      // ----------------------------------------------------------------------
      // 3. ルーム参加リクエスト（ゲストからの照会）
      // ----------------------------------------------------------------------
      case "JOIN_REQUEST": {
        const targetCode = (payload && payload.code) || roomCode;
        const player = payload && payload.player;
        if (!targetCode || !player) return;

        const roomEntry = rooms.get(targetCode);

        // ルームが存在しない場合は即座にエラーを返す（タイムアウトを待たせない）
        if (!roomEntry) {
          sendJson(ws, {
            type: "ROOM_NOT_FOUND",
            roomCode: targetCode,
            payload: {
              targetId: player.id,
              reason: `ルーム番号「${targetCode}」は存在しないか、すでに解散しています。`
            }
          });
          return;
        }

        // 満員または試合開始済みチェック
        const currentRoom = roomEntry.roomData;
        if (currentRoom.status !== "waiting") {
          sendJson(ws, {
            type: "JOIN_REJECTED",
            roomCode: targetCode,
            payload: {
              targetId: player.id,
              reason: "すでに試合が開始されているため参加できません。"
            }
          });
          return;
        }
        if (currentRoom.players.length >= currentRoom.settings.maxPlayers) {
          sendJson(ws, {
            type: "JOIN_REJECTED",
            roomCode: targetCode,
            payload: {
              targetId: player.id,
              reason: "ルームが満員です。"
            }
          });
          return;
        }

        // ゲストのWebSocketをルームに登録し、ホストへ参加リクエストを転送
        ws.roomCode = targetCode;
        ws.playerId = player.id;
        roomEntry.clients.set(player.id, ws);

        console.log(`[JOIN REQUEST] プレイヤー ${player.name} (${player.id}) -> ルーム ${targetCode}`);

        // ホストへJOIN_REQUESTを転送（ホストが承認してROOM_SYNCを返す流れ）
        const hostWs = roomEntry.clients.get(currentRoom.hostId);
        if (hostWs && hostWs.readyState === WebSocket.OPEN) {
          sendJson(hostWs, {
            type: "JOIN_REQUEST",
            roomCode: targetCode,
            senderId: player.id,
            payload: { code: targetCode, player }
          });
        } else {
          sendJson(ws, {
            type: "JOIN_REJECTED",
            roomCode: targetCode,
            payload: {
              targetId: player.id,
              reason: "ホストとの通信が確立できませんでした。"
            }
          });
        }
        break;
      }

      // ----------------------------------------------------------------------
      // 4. ルーム状態同期（ホスト → 全ゲストへ配信）
      // ----------------------------------------------------------------------
      case "ROOM_SYNC": {
        const targetCode = roomCode || (payload && payload.room && payload.room.code);
        if (!targetCode || !payload || !payload.room) return;

        const roomEntry = rooms.get(targetCode);
        if (roomEntry) {
          roomEntry.roomData = payload.room;
          broadcastToRoom(
            targetCode,
            {
              type: "ROOM_SYNC",
              roomCode: targetCode,
              senderId,
              payload
            },
            senderId
          );
        }
        break;
      }

      // ----------------------------------------------------------------------
      // 5. プレイヤーアクション（ゲスト → ホストへ集約転送）
      // ----------------------------------------------------------------------
      case "PLAYER_ACTION": {
        const targetCode = roomCode || ws.roomCode;
        const roomEntry = rooms.get(targetCode);
        if (!roomEntry) return;

        // 退出アクションの場合はサーバー側のクライアント一覧からも削除
        if (payload && payload.action === "LEAVE_ROOM" && payload.playerId) {
          roomEntry.clients.delete(payload.playerId);
          ws.roomCode = null;
        }

        const hostId = roomEntry.roomData.hostId;
        const hostWs = roomEntry.clients.get(hostId);
        if (hostWs && hostWs.readyState === WebSocket.OPEN) {
          sendJson(hostWs, {
            type: "PLAYER_ACTION",
            roomCode: targetCode,
            senderId,
            payload
          });
        }
        break;
      }

      // ----------------------------------------------------------------------
      // 6. 再接続リクエスト
      // ----------------------------------------------------------------------
      case "RECONNECT": {
        const targetCode = (payload && payload.roomCode) || roomCode;
        const pid = (payload && payload.playerId) || senderId;
        const roomEntry = rooms.get(targetCode);

        if (!roomEntry) {
          sendJson(ws, {
            type: "ROOM_NOT_FOUND",
            roomCode: targetCode,
            payload: { targetId: pid, reason: "再接続先のルームが見つかりませんでした。" }
          });
          return;
        }

        ws.roomCode = targetCode;
        ws.playerId = pid;
        roomEntry.clients.set(pid, ws);

        console.log(`[RECONNECT] プレイヤー再接続: ${pid} -> ルーム ${targetCode}`);

        // ルーム内の他メンバーへ再接続を通知
        broadcastToRoom(
          targetCode,
          {
            type: "RECONNECT",
            roomCode: targetCode,
            senderId: pid,
            payload: { playerId: pid }
          },
          pid
        );

        // サーバーが保持している最新ルーム状態も即座に返送
        sendJson(ws, {
          type: "ROOM_SYNC_FORCE",
          roomCode: targetCode,
          payload: { room: roomEntry.roomData, event: "RECONNECT_SYNC" }
        });
        break;
      }

      default:
        // その他のカスタムメッセージは同ルーム内へ中継
        if (roomCode && rooms.has(roomCode)) {
          broadcastToRoom(roomCode, msg, senderId);
        }
        break;
    }
  });

  // --------------------------------------------------------------------------
  // 切断時の処理
  // --------------------------------------------------------------------------
  ws.on("close", () => {
    const { roomCode, playerId } = ws;
    if (!roomCode || !playerId) return;

    const roomEntry = rooms.get(roomCode);
    if (!roomEntry) return;

    // 同じplayerIdで既に新しい接続が張られていなければ削除＆切断通知
    if (roomEntry.clients.get(playerId) === ws) {
      roomEntry.clients.delete(playerId);
      console.log(`[DISCONNECTED] プレイヤー切断: ${playerId} (ルーム: ${roomCode})`);

      broadcastToRoom(roomCode, {
        type: "PLAYER_DISCONNECTED",
        roomCode,
        senderId: playerId,
        payload: { playerId }
      });

      // ルーム内に接続中の人間が誰もいなくなったら10分後にメモリ解放
      if (roomEntry.clients.size === 0) {
        setTimeout(() => {
          const check = rooms.get(roomCode);
          if (check && check.clients.size === 0) {
            rooms.delete(roomCode);
            console.log(`[CLEANUP] 空ルームを削除しました: ${roomCode}`);
          }
        }, 10 * 60 * 1000);
      }
    }
  });
});

// サーバー起動
server.listen(PORT, () => {
  console.log(`====================================================`);
  console.log(`🏇 競馬王 WebSocketサーバー起動完了 (PORT: ${PORT})`);
  console.log(`====================================================`);
});
