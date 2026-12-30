// // VideoConnectServer/index.js
// require("dotenv").config();
// const express = require("express");
// const http = require("http");
// const cors = require("cors");
// const crypto = require("crypto");
// const { Server } = require("socket.io");

// const app = express();
// app.use(cors());
// app.use(express.json());

// const server = http.createServer(app);

// const io = new Server(server, {
//   cors: {
//     origin: "*",
//     methods: ["GET", "POST"],
//   },
//   pingInterval: 4000,
//   pingTimeout: 7000,
//   transports: ["websocket", "polling"],
// });

// const PORT = process.env.PORT || 5000;

// // ============================================================================
// // ⚙️ LIFECYCLE CONSTANTS (STRICT SEPARATION OF MATCHMAKING VS ACTIVE CALL)
// // ============================================================================
// const SERVER_INSTANCE_ID = `srv_${Date.now()}_${crypto
//   .randomBytes(4)
//   .toString("hex")}`;
// const QUEUE_MAX_WAIT_MS = 10000; // Strict 10.0s maximum matchmaking queue duration
// const QUEUE_HEARTBEAT_EXPIRY_MS = 4000; // Evict waiting user if queue pings stop > 4s
// const TRANSITION_HOLD_MAX_MS = 7500; // Max time allowed in 2s hold before both enter InCall
// const ACTIVE_CALL_DISCONNECT_TIMEOUT_MS = 8000; // Network loss / force-close detection timeout
// const ACTIVE_CALL_HEARTBEAT_LEASE_MS = 25000; // Lease expiry if client stops all heartbeats/packets
// const PROTECTED_DIALOG_GRACE_MS = 25000; // Grace window while picking gallery image or BT permission

// // ============================================================================
// // 📝 PRIVACY-SAFE STRUCTURED LOGGER (NEVER LOGS SENSITIVE SDP PAYLOADS)
// // ============================================================================
// function logEvent(category, message, details = null) {
//   const ts = new Date().toISOString();
//   if (details !== null && details !== undefined) {
//     console.log(
//       `[${ts}] [${category}] ${message} ->`,
//       typeof details === "object" ? JSON.stringify(details) : details
//     );
//   } else {
//     console.log(`[${ts}] [${category}] ${message}`);
//   }
// }

// // ============================================================================
// // 🗂️ TEMPORARY IN-MEMORY STORES ONLY (ZERO DATABASE STORAGE)
// // ============================================================================
// const waitingQueue = new Map(); // emailKey -> queueEntry
// const activeRooms = new Map(); // roomId (20-char) -> roomObject
// const userToSocket = new Map(); // emailKey -> socket.id
// const socketToUser = new Map(); // socket.id -> emailKey
// const userToRoom = new Map(); // emailKey -> roomId
// const userSessionGen = new Map(); // emailKey -> monotonic integer generation counter
// const cancelledAttempts = new Set(); // attemptId (blocks late matches on aborted attempts)
// const userProtectedUntil = new Map(); // emailKey -> timestamp
// const matchingLocks = new Set(); // emailKey (atomic 1-to-1 lock)
// const queueTimers = new Map(); // emailKey -> Timeout (10s matchmaking timer)
// const disconnectTimers = new Map(); // emailKey -> Timeout (disconnect/force-close timer)

// const ID_CHARS =
//   "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
// function generateRoomId(length = 20) {
//   let result = "";
//   const randomBytes = crypto.randomBytes(length);
//   for (let i = 0; i < length; i++) {
//     result += ID_CHARS[randomBytes[i] % ID_CHARS.length];
//   }
//   return activeRooms.has(result) ? generateRoomId(length) : result;
// }

// function generateAttemptId() {
//   return `att_${Date.now()}_${crypto.randomBytes(4).toString("hex")}`;
// }

// function nextUserGeneration(emailKey) {
//   const nextGen = (userSessionGen.get(emailKey) || 0) + 1;
//   userSessionGen.set(emailKey, nextGen);
//   return nextGen;
// }

// function clearQueueTimer(emailKey) {
//   const timer = queueTimers.get(emailKey);
//   if (timer) {
//     clearTimeout(timer);
//     queueTimers.delete(emailKey);
//   }
// }

// function clearDisconnectTimer(emailKey) {
//   const timer = disconnectTimers.get(emailKey);
//   if (timer) {
//     clearTimeout(timer);
//     disconnectTimers.delete(emailKey);
//   }
// }

// // Idempotent Queue Removal: Cancels timers, marks attempt cancelled, and frees memory
// function removeFromWaitingQueue(
//   emailKey,
//   reason = "removed",
//   markAttemptCancelled = true
// ) {
//   if (!emailKey) return;
//   clearQueueTimer(emailKey);
//   const existing = waitingQueue.get(emailKey);
//   if (existing) {
//     if (markAttemptCancelled && existing.attemptId) {
//       cancelledAttempts.add(existing.attemptId);
//       setTimeout(() => cancelledAttempts.delete(existing.attemptId), 30000);
//     }
//     waitingQueue.delete(emailKey);
//     logEvent("QUEUE_REMOVE", `Removed ${emailKey} from waitingQueue`, {
//       attemptId: existing.attemptId,
//       reason,
//       remainingInQueue: waitingQueue.size,
//     });
//   }
//   matchingLocks.delete(emailKey);
// }

// // Zombie-Safe Socket Binder: Binds user to current socket & updates active room heartbeat
// function bindUserSocket(email, socket) {
//   if (!email || !socket) return null;
//   const emailKey = String(email).trim().toLowerCase();

//   clearDisconnectTimer(emailKey);

//   const prevSocketId = userToSocket.get(emailKey);
//   if (prevSocketId && prevSocketId !== socket.id) {
//     socketToUser.delete(prevSocketId);
//     const oldSock = io.sockets.sockets.get(prevSocketId);
//     if (oldSock) {
//       try {
//         oldSock.disconnect(true);
//       } catch (e) {}
//     }
//   }

//   userToSocket.set(emailKey, socket.id);
//   socketToUser.set(socket.id, emailKey);

//   const qEntry = waitingQueue.get(emailKey);
//   if (qEntry) {
//     qEntry.socketId = socket.id;
//     qEntry.lastPing = Date.now();
//   }

//   const activeRoomId = userToRoom.get(emailKey);
//   if (activeRoomId && activeRooms.has(activeRoomId)) {
//     socket.join(activeRoomId);
//     const room = activeRooms.get(activeRoomId);
//     room.lastHeartbeat = Date.now();
//     if (String(room.caller).toLowerCase() === emailKey) {
//       room.callerLastHeartbeat = Date.now();
//     } else if (String(room.callee).toLowerCase() === emailKey) {
//       room.calleeLastHeartbeat = Date.now();
//     }
//   }

//   return emailKey;
// }

// // ============================================================================
// // 🛡️ STALE SIGNALING VALIDATOR (SECTION H)
// // Verifies room exists, sender belongs to room, and recipient is still in room
// // ============================================================================
// function validateSignalingParticipant(roomId, socket, explicitEmail = null) {
//   if (!roomId || !activeRooms.has(roomId)) return null;
//   const room = activeRooms.get(roomId);
//   if (!room || room.status !== "active") return null;

//   const senderKey = explicitEmail
//     ? String(explicitEmail).trim().toLowerCase()
//     : socketToUser.get(socket.id);
//   if (!senderKey) return null;

//   const callerKey = String(room.caller || "").toLowerCase();
//   const calleeKey = String(room.callee || "").toLowerCase();

//   if (senderKey !== callerKey && senderKey !== calleeKey) return null;
//   if (userToRoom.get(senderKey) !== roomId) return null;

//   const recipientKey = senderKey === callerKey ? calleeKey : callerKey;
//   if (userToRoom.get(recipientKey) !== roomId) return null;

//   const now = Date.now();
//   room.lastHeartbeat = now;
//   if (senderKey === callerKey) {
//     room.callerLastHeartbeat = now;
//   } else {
//     room.calleeLastHeartbeat = now;
//   }

//   return {
//     room,
//     senderKey,
//     recipientKey,
//     isCaller: senderKey === callerKey,
//     recipientSocketId: userToSocket.get(recipientKey),
//   };
// }

// // ============================================================================
// // 🔍 BIDIRECTIONAL FILTER & DAILY LIMIT COMPATIBILITY CHECK
// // ============================================================================
// function evaluateCompatibility(userA, userB) {
//   const genderA = userA.gender ? String(userA.gender).toLowerCase() : null;
//   const genderB = userB.gender ? String(userB.gender).toLowerCase() : null;
//   const limitA = userA.dailyMatchLimit || 3;
//   const limitB = userB.dailyMatchLimit || 3;

//   if (!userA.isVip) {
//     if (
//       genderA === "male" &&
//       genderB === "female" &&
//       (userA.femaleConnectCount || 0) >= limitA
//     ) {
//       return {
//         compatible: false,
//         reason: `${userA.email} hit daily female limit (${limitA})`,
//       };
//     }
//     if (
//       genderA === "female" &&
//       genderB === "male" &&
//       (userA.maleConnectCount || 0) >= limitA
//     ) {
//       return {
//         compatible: false,
//         reason: `${userA.email} hit daily male limit (${limitA})`,
//       };
//     }
//   }

//   if (!userB.isVip) {
//     if (
//       genderB === "male" &&
//       genderA === "female" &&
//       (userB.femaleConnectCount || 0) >= limitB
//     ) {
//       return {
//         compatible: false,
//         reason: `${userB.email} hit daily female limit (${limitB})`,
//       };
//     }
//     if (
//       genderB === "female" &&
//       genderA === "male" &&
//       (userB.maleConnectCount || 0) >= limitB
//     ) {
//       return {
//         compatible: false,
//         reason: `${userB.email} hit daily male limit (${limitB})`,
//       };
//     }
//   }

//   const bHasFilters =
//     userB.filterGender ||
//     userB.filterLocation ||
//     userB.filterAgeMin ||
//     userB.filterAgeMax ||
//     (Array.isArray(userB.filterMaritalStatus) &&
//       userB.filterMaritalStatus.length > 0);

//   const aMatchesB =
//     !bHasFilters ||
//     ((!userB.filterGender ||
//       userB.filterGender === "Both" ||
//       String(userB.filterGender).toLowerCase() === genderA) &&
//       (!userB.filterLocation ||
//         (userA.location &&
//           String(userA.location).toLowerCase() ===
//             String(userB.filterLocation).toLowerCase())) &&
//       (!userB.filterMaritalStatus?.length ||
//         userB.filterMaritalStatus.includes(userA.maritalStatus)) &&
//       (!userB.filterAgeMin ||
//         (userA.age && userA.age >= userB.filterAgeMin)) &&
//       (!userB.filterAgeMax ||
//         (userA.age && userA.age <= userB.filterAgeMax)));

//   if (!aMatchesB) {
//     return {
//       compatible: false,
//       reason: `${userA.email} did not match ${userB.email}'s filters`,
//     };
//   }

//   const aHasFilters =
//     userA.filterGender ||
//     userA.filterLocation ||
//     userA.filterAgeMin ||
//     userA.filterAgeMax ||
//     (Array.isArray(userA.filterMaritalStatus) &&
//       userA.filterMaritalStatus.length > 0);

//   const bMatchesA =
//     !aHasFilters ||
//     ((!userA.filterGender ||
//       userA.filterGender === "Both" ||
//       String(userA.filterGender).toLowerCase() === genderB) &&
//       (!userA.filterLocation ||
//         (userB.location &&
//           String(userB.location).toLowerCase() ===
//             String(userA.filterLocation).toLowerCase())) &&
//       (!userA.filterMaritalStatus?.length ||
//         userA.filterMaritalStatus.includes(userB.maritalStatus)) &&
//       (!userA.filterAgeMin ||
//         (userB.age && userB.age >= userA.filterAgeMin)) &&
//       (!userA.filterAgeMax ||
//         (userB.age && userB.age <= userA.filterAgeMax)));

//   if (!bMatchesA) {
//     return {
//       compatible: false,
//       reason: `${userB.email} did not match ${userA.email}'s filters`,
//     };
//   }

//   return { compatible: true, reason: "Bidirectional filters matched" };
// }

// // ============================================================================
// // 🧹 IDEMPOTENT ROOM TEARDOWN & PARTNER NOTIFICATION (SECTIONS D, E, G)
// // ============================================================================
// function destroyRoomAndNotifyPartner(roomId, leaverEmail, reason = "ended") {
//   if (!roomId || !activeRooms.has(roomId)) return;
//   const room = activeRooms.get(roomId);

//   // Mark terminated and delete from activeRooms immediately so no further signaling is forwarded
//   room.status = "terminated";
//   room.offer = null;
//   room.answer = null;
//   room.callerCandidates = [];
//   room.calleeCandidates = [];
//   room.iceRestartOffer = null;
//   room.iceRestartAnswer = null;
//   activeRooms.delete(roomId);

//   const callerKey = String(room.caller || "").toLowerCase();
//   const calleeKey = String(room.callee || "").toLowerCase();
//   const leaverKey = String(leaverEmail || "").toLowerCase();

//   clearDisconnectTimer(callerKey);
//   clearDisconnectTimer(calleeKey);

//   if (userToRoom.get(callerKey) === roomId) userToRoom.delete(callerKey);
//   if (userToRoom.get(calleeKey) === roomId) userToRoom.delete(calleeKey);

//   // Leave Socket.IO room channel on both sockets
//   const callerSockId = userToSocket.get(callerKey);
//   const calleeSockId = userToSocket.get(calleeKey);
//   if (callerSockId) io.sockets.sockets.get(callerSockId)?.leave(roomId);
//   if (calleeSockId) io.sockets.sockets.get(calleeSockId)?.leave(roomId);

//   const partnerKey = leaverKey === callerKey ? calleeKey : callerKey;
//   const partnerEmail = leaverKey === callerKey ? room.callee : room.caller;
//   const partnerSocketId = userToSocket.get(partnerKey);

//   const durationSec = Math.round(
//     (Date.now() - (room.createdAtMs || Date.now())) / 1000
//   );

//   logEvent("ROOM_DESTROYED", `Room ${roomId} terminated & wiped from memory`, {
//     roomId,
//     caller: room.caller,
//     callee: room.callee,
//     endedBy: leaverEmail || "system",
//     reason,
//     durationSec: `${durationSec}s`,
//     remainingActiveRooms: activeRooms.size,
//   });

//   if (!partnerSocketId) return;

//   const cleanReason = String(reason || "ended").toLowerCase();
//   const isNext = cleanReason === "next";
//   const isLost =
//     cleanReason === "disconnected" || cleanReason.includes("internet");

//   // Emit both transition-hold and active-call teardown events so partner is alerted regardless of screen
//   io.to(partnerSocketId).emit("partner_disconnected_requeue", {
//     roomId,
//     action: cleanReason,
//     reason: cleanReason,
//     by: leaverEmail,
//     timestamp: Date.now(),
//   });

//   io.to(partnerSocketId).emit("room_ended", {
//     roomId,
//     status: cleanReason,
//     endedBy: leaverEmail,
//     endedReason: cleanReason,
//     timestamp: Date.now(),
//   });

//   io.to(partnerSocketId).emit("call_alert", {
//     roomId,
//     action: cleanReason,
//     title: isNext
//       ? "Stranger left"
//       : isLost
//       ? "Connection Lost ⚠️"
//       : "User Has Left",
//     message: isNext
//       ? "User is looking for someone else"
//       : isLost
//       ? "User has lost the connection"
//       : "The user has ended the call",
//     by: leaverEmail,
//     timestamp: Date.now(),
//   });

//   logEvent("PARTNER_NOTIFIED", `Notified ${partnerEmail} of room teardown`, {
//     roomId,
//     reason: cleanReason,
//   });
// }

// // ============================================================================
// // ⚡ SOCKET.IO CONNECTION & REAL-TIME LIFECYCLE ENGINE
// // ============================================================================
// io.on("connection", (socket) => {
//   logEvent("SOCKET_CONNECTED", `New socket connected: ${socket.id}`);

//   // Send server instance ID immediately so client detects server restarts (Section F)
//   socket.emit("server_hello", {
//     serverInstanceId: SERVER_INSTANCE_ID,
//     timestamp: Date.now(),
//   });

//   // Update room heartbeat automatically whenever any packet arrives from this socket
//   socket.conn.on("packet", () => {
//     const emailKey = socketToUser.get(socket.id);
//     if (!emailKey) return;
//     const now = Date.now();

//     const qEntry = waitingQueue.get(emailKey);
//     if (qEntry) {
//       qEntry.lastPing = now;
//     }

//     const rId = userToRoom.get(emailKey);
//     if (rId && activeRooms.has(rId)) {
//       const room = activeRooms.get(rId);
//       room.lastHeartbeat = now;
//       if (String(room.caller).toLowerCase() === emailKey) {
//         room.callerLastHeartbeat = now;
//       } else {
//         room.calleeLastHeartbeat = now;
//       }
//     }
//   });

//   // 1. REGISTER USER
//   socket.on("register_user", (payload) => {
//     if (!payload?.email) return;
//     const email = String(payload.email).trim();
//     const emailKey = bindUserSocket(email, socket);

//     // Section F: If client thinks it is in a room that no longer exists (e.g. after server restart), tell client immediately
//     if (payload.roomId && !activeRooms.has(payload.roomId)) {
//       socket.emit("room_ended", {
//         roomId: payload.roomId,
//         status: "server_restarted",
//         endedReason: "disconnected",
//         timestamp: Date.now(),
//       });
//     }

//     logEvent("USER_REGISTERED", `User registered: ${email}`, {
//       socketId: socket.id,
//       screen: payload.screen || "unknown",
//       activeRoomId: userToRoom.get(emailKey) || null,
//     });
//   });

//   // 2. GALLERY / PERMISSION DIALOG PROTECTION FLAG
//   socket.on("ad_status", (payload) => {
//     const email = payload?.email || socketToUser.get(socket.id);
//     if (!email) return;
//     const key = String(email).toLowerCase();
//     if (payload?.isActive) {
//       userProtectedUntil.set(key, Date.now() + PROTECTED_DIALOG_GRACE_MS);
//     } else {
//       userProtectedUntil.delete(key);
//     }
//   });

//   // 3. JOIN MATCHMAKING QUEUE (Strict 10s Timeout, Unique Attempt ID, Atomic 1-to-1 Pairing)
//   socket.on("queue_join", (payload) => {
//     if (!payload?.email) return;
//     const myEmail = String(payload.email).trim();
//     const myKey = bindUserSocket(myEmail, socket);
//     const now = Date.now();
//     const incomingAttemptId = payload.attemptId || generateAttemptId();

//     if (cancelledAttempts.has(incomingAttemptId)) {
//       return;
//     }

//     // Protect newly created match if a duplicate socket packet arrives within 4s
//     const existingRoomId = userToRoom.get(myKey);
//     if (existingRoomId && activeRooms.has(existingRoomId)) {
//       const existingRoom = activeRooms.get(existingRoomId);
//       const roomAgeMs = now - (existingRoom.createdAtMs || 0);

//       if (!payload.forceNewSearch && roomAgeMs < 4000) {
//         const myRole =
//           String(existingRoom.caller).toLowerCase() === myKey
//             ? "caller"
//             : "callee";
//         const partnerProfile =
//           myRole === "caller"
//             ? existingRoom.calleeProfile
//             : existingRoom.callerProfile;

//         socket.join(existingRoomId);
//         socket.emit("match_established_sync", {
//           roomId: existingRoomId,
//           attemptId: incomingAttemptId,
//           role: myRole,
//           partnerEmail: partnerProfile.email,
//           partnerGender: partnerProfile.gender,
//           partnerProfile,
//           roomData: existingRoom,
//         });
//         return;
//       }

//       // If starting a fresh search (e.g., after NEXT or RETRY), terminate previous room first
//       destroyRoomAndNotifyPartner(existingRoomId, myEmail, "left");
//     }

//     if (matchingLocks.has(myKey)) return;
//     matchingLocks.add(myKey);

//     // Remove any previous queue entry for this user before registering the new attempt
//     removeFromWaitingQueue(myKey, "new_attempt_started", false);
//     const mySessionGen = nextUserGeneration(myKey);

//     const myCountry = String(payload.location || "INDIA")
//       .trim()
//       .toUpperCase();
//     const myEntry = {
//       attemptId: incomingAttemptId,
//       sessionGen: mySessionGen,
//       socketId: socket.id,
//       email: myEmail,
//       uid: payload.uid || null,
//       name: payload.name || "Stranger",
//       timeZone: payload.timeZone || "Asia/Kolkata",
//       mode: payload.mode || "video",
//       age: Number(payload.age) || null,
//       gender: payload.gender || null,
//       location: myCountry,
//       maritalStatus: payload.maritalStatus || null,
//       filterGender: payload.filterGender || null,
//       filterLocation: payload.filterLocation || null,
//       filterMaritalStatus: Array.isArray(payload.filterMaritalStatus)
//         ? payload.filterMaritalStatus
//         : [],
//       filterAgeMin: Number(payload.filterAgeMin) || null,
//       filterAgeMax: Number(payload.filterAgeMax) || null,
//       isVip: Boolean(payload.isVip),
//       femaleConnectCount: Number(payload.femaleConnectCount) || 0,
//       maleConnectCount: Number(payload.maleConnectCount) || 0,
//       dailyMatchLimit: Number(payload.dailyMatchLimit) || 3,
//       joinedAt: now,
//       lastPing: now,
//     };

//     logEvent("QUEUE_JOIN", `🔍 User searching: ${myEmail}`, {
//       attemptId: myEntry.attemptId,
//       sessionGen: mySessionGen,
//       gender: myEntry.gender,
//       age: myEntry.age,
//       location: myEntry.location,
//       isVip: myEntry.isVip,
//       waitingInQueue: waitingQueue.size,
//     });

//     let matchedPartner = null;

//     // Scan waitingQueue for a compatible partner (Atomic 1-to-1 Lock)
//     for (const [candKey, candidate] of waitingQueue.entries()) {
//       if (candKey === myKey) continue;
//       if (matchingLocks.has(candKey)) continue;
//       if (userToRoom.has(candKey)) {
//         removeFromWaitingQueue(candKey, "already_in_room", false);
//         continue;
//       }

//       const candSocketId = userToSocket.get(candKey) || candidate.socketId;
//       const candSocket = io.sockets.sockets.get(candSocketId);

//       if (
//         !candSocket ||
//         !candSocket.connected ||
//         cancelledAttempts.has(candidate.attemptId) ||
//         userSessionGen.get(candKey) !== candidate.sessionGen ||
//         now - candidate.lastPing > QUEUE_HEARTBEAT_EXPIRY_MS ||
//         now - candidate.joinedAt >= QUEUE_MAX_WAIT_MS
//       ) {
//         removeFromWaitingQueue(candKey, "stale_or_expired_candidate", true);
//         continue;
//       }

//       const check = evaluateCompatibility(myEntry, candidate);
//       if (check.compatible) {
//         // Lock & remove candidate synchronously so no 3rd user can ever match with them
//         matchingLocks.add(candKey);
//         removeFromWaitingQueue(candKey, "matched_1_to_1", false);
//         matchedPartner = { ...candidate, socketId: candSocketId };
//         break;
//       } else {
//         logEvent(
//           "QUEUE_SKIP",
//           `Skipped ${myEmail} <-> ${candidate.email}: ${check.reason}`
//         );
//       }
//     }

//     // 🎉 1-TO-1 MATCH ESTABLISHED: Cancel Both Queue Timers & Create Room in Memory
//     if (matchedPartner) {
//       const partnerKey = matchedPartner.email.toLowerCase();
//       removeFromWaitingQueue(myKey, "matched_1_to_1", false);
//       removeFromWaitingQueue(partnerKey, "matched_1_to_1", false);

//       // Verify neither user aborted or disconnected during the microsecond of matching
//       const mySock = io.sockets.sockets.get(socket.id);
//       const partnerSock = io.sockets.sockets.get(matchedPartner.socketId);
//       if (
//         !mySock ||
//         !mySock.connected ||
//         !partnerSock ||
//         !partnerSock.connected ||
//         cancelledAttempts.has(incomingAttemptId) ||
//         cancelledAttempts.has(matchedPartner.attemptId)
//       ) {
//         matchingLocks.delete(myKey);
//         matchingLocks.delete(partnerKey);
//         return;
//       }

//       const roomId = generateRoomId(20);
//       const waitTimeMs = now - matchedPartner.joinedAt;

//       const callerProfile = {
//         email: matchedPartner.email,
//         uid: matchedPartner.uid || null,
//         name: matchedPartner.name || "Stranger",
//         gender: matchedPartner.gender || null,
//         country: matchedPartner.location || "INDIA",
//         timeZone: matchedPartner.timeZone || "Asia/Kolkata",
//         isVip: Boolean(matchedPartner.isVip),
//       };

//       const calleeProfile = {
//         email: myEntry.email,
//         uid: myEntry.uid || null,
//         name: myEntry.name || "Stranger",
//         gender: myEntry.gender || null,
//         country: myEntry.location || "INDIA",
//         timeZone: myEntry.timeZone || "Asia/Kolkata",
//         isVip: Boolean(myEntry.isVip),
//       };

//       const roomObject = {
//         roomId,
//         caller: matchedPartner.email,
//         callee: myEntry.email,
//         callerAttemptId: matchedPartner.attemptId,
//         calleeAttemptId: myEntry.attemptId,
//         callerUid: matchedPartner.uid || null,
//         calleeUid: myEntry.uid || null,
//         callerName: callerProfile.name,
//         calleeName: calleeProfile.name,
//         callerTimeZone: callerProfile.timeZone,
//         calleeTimeZone: calleeProfile.timeZone,
//         callerIsVip: callerProfile.isVip,
//         calleeIsVip: calleeProfile.isVip,
//         callerCountry: callerProfile.country,
//         calleeCountry: calleeProfile.country,
//         callerProfile,
//         calleeProfile,
//         callerMuted: false,
//         calleeMuted: false,
//         callerVideoOff: false,
//         calleeVideoOff: false,
//         callerFilter: 0,
//         calleeFilter: 0,
//         callerPrivacy: false,
//         calleePrivacy: false,
//         callerQuality: "240 kbps • 360p",
//         calleeQuality: "240 kbps • 360p",
//         offer: null,
//         answer: null,
//         callerCandidates: [],
//         calleeCandidates: [],
//         iceRestartOffer: null,
//         iceRestartAnswer: null,
//         iceRestartRequest: null,
//         lastGift: null,
//         lastHeartbeat: now,
//         callerLastHeartbeat: now,
//         calleeLastHeartbeat: now,
//         createdAt: new Date(now).toISOString(),
//         createdAtMs: now,
//         callerEnteredInCall: false,
//         calleeEnteredInCall: false,
//         enteredInCall: false,
//         status: "active",
//       };

//       activeRooms.set(roomId, roomObject);
//       userToRoom.set(partnerKey, roomId);
//       userToRoom.set(myKey, roomId);

//       partnerSock.join(roomId);
//       mySock.join(roomId);

//       logEvent(
//         "MATCH_ESTABLISHED",
//         `🎉 1-TO-1 MATCH: ${matchedPartner.email} (Caller) <-> ${myEntry.email} (Callee)`,
//         {
//           roomId,
//           callerAttemptId: matchedPartner.attemptId,
//           calleeAttemptId: myEntry.attemptId,
//           partnerWaitTimeMs: `${waitTimeMs}ms`,
//           activeRoomsTotal: activeRooms.size,
//           remainingQueueSize: waitingQueue.size,
//         }
//       );

//       io.to(matchedPartner.socketId).emit("match_established_sync", {
//         roomId,
//         attemptId: matchedPartner.attemptId,
//         role: "caller",
//         partnerEmail: calleeProfile.email,
//         partnerGender: calleeProfile.gender,
//         partnerProfile: calleeProfile,
//         roomData: roomObject,
//       });

//       io.to(myEntry.socketId).emit("match_established_sync", {
//         roomId,
//         attemptId: myEntry.attemptId,
//         role: "callee",
//         partnerEmail: callerProfile.email,
//         partnerGender: callerProfile.gender,
//         partnerProfile: callerProfile,
//         roomData: roomObject,
//       });

//       matchingLocks.delete(myKey);
//       matchingLocks.delete(partnerKey);
//       return;
//     }

//     // No match yet -> Register in waitingQueue with strict 10-second server timeout
//     waitingQueue.set(myKey, myEntry);
//     matchingLocks.delete(myKey);

//     logEvent("QUEUE_WAITING", `⏳ ${myEmail} waiting in queue (10s max)`, {
//       attemptId: myEntry.attemptId,
//       waitingCount: waitingQueue.size,
//     });

//     clearQueueTimer(myKey);
//     const expiryTimer = setTimeout(() => {
//       const currentEntry = waitingQueue.get(myKey);
//       // Session & attempt validation: ignore if already matched or on a newer attempt
//       if (
//         !currentEntry ||
//         currentEntry.attemptId !== incomingAttemptId ||
//         currentEntry.sessionGen !== mySessionGen ||
//         userToRoom.has(myKey)
//       ) {
//         return;
//       }

//       removeFromWaitingQueue(myKey, "10s_server_timeout", true);
//       logEvent(
//         "QUEUE_TIMEOUT_10S",
//         `⏰ 10s elapsed — auto-removed ${myEmail} from waitingQueue`,
//         { attemptId: incomingAttemptId }
//       );

//       const curSockId = userToSocket.get(myKey) || socket.id;
//       io.to(curSockId).emit("queue_expired_10s", {
//         email: myEmail,
//         attemptId: incomingAttemptId,
//         timestamp: Date.now(),
//       });
//     }, QUEUE_MAX_WAIT_MS);

//     queueTimers.set(myKey, expiryTimer);
//   });

//   // 4. QUEUE & TRANSITION HOLD HEARTBEAT PING
//   socket.on("queue_ping", (payload) => {
//     if (!payload?.email) return;
//     const emailKey = bindUserSocket(payload.email, socket);
//     const now = Date.now();

//     const qEntry = waitingQueue.get(emailKey);
//     if (qEntry) {
//       qEntry.lastPing = now;
//     }

//     if (payload.roomId && activeRooms.has(payload.roomId)) {
//       const room = activeRooms.get(payload.roomId);
//       room.lastHeartbeat = now;
//       if (String(room.caller).toLowerCase() === emailKey) {
//         room.callerLastHeartbeat = now;
//       } else {
//         room.calleeLastHeartbeat = now;
//       }
//     }

//     socket.emit("queue_pong", {
//       attemptId: payload.attemptId || null,
//       timestamp: now,
//     });
//   });

//   // 5. IMMEDIATE QUEUE REMOVAL / ABORT (SECTION C)
//   socket.on("queue_leave", (payload) => {
//     const email = payload?.email || socketToUser.get(socket.id);
//     if (!email) return;
//     const key = String(email).trim().toLowerCase();

//     if (payload?.attemptId) {
//       cancelledAttempts.add(payload.attemptId);
//     }

//     nextUserGeneration(key);
//     removeFromWaitingQueue(key, payload?.reason || "queue_leave", true);

//     if (payload?.explicitAbort === true) {
//       const roomId = payload.roomId || userToRoom.get(key);
//       if (roomId) {
//         logEvent(
//           "ABORT_DURING_HOLD",
//           `🛑 ${email} explicitly aborted room ${roomId} (${payload.reason})`
//         );
//         destroyRoomAndNotifyPartner(
//           roomId,
//           email,
//           payload.dropStatus || payload.reason || "left"
//         );
//       }
//     }
//   });

//   // 6. ENTERED INCALL SCREEN (CANCELS ALL MATCHMAKING TIMERS — SECTION A.6)
//   socket.on("entered_incall", (payload) => {
//     const { roomId, email, role } = payload || {};
//     const key = email ? bindUserSocket(email, socket) : null;
//     if (key) {
//       removeFromWaitingQueue(key, "entered_incall", false);
//     }

//     if (!roomId || !activeRooms.has(roomId)) {
//       socket.emit("room_ended", {
//         roomId,
//         status: "left",
//         endedReason: "left",
//       });
//       return;
//     }

//     const room = activeRooms.get(roomId);
//     const now = Date.now();
//     if (
//       String(role).toLowerCase() === "caller" ||
//       key === String(room.caller).toLowerCase()
//     ) {
//       room.callerEnteredInCall = true;
//       room.callerLastHeartbeat = now;
//     } else {
//       room.calleeEnteredInCall = true;
//       room.calleeLastHeartbeat = now;
//     }
//     room.enteredInCall = Boolean(
//       room.callerEnteredInCall && room.calleeEnteredInCall
//     );
//     room.lastHeartbeat = now;
//     socket.join(roomId);

//     logEvent("ENTERED_INCALL", `🚀 ${email} (${role}) entered InCallScreen`, {
//       roomId,
//       bothEntered: room.enteredInCall,
//     });
//   });

//   // ==========================================================================
//   // 🎥 INCALL WEBRTC SIGNALING & STATE SYNC (WITH STALE SIGNALING PROTECTION)
//   // ==========================================================================
//   socket.on("join_room", (payload, callback) => {
//     const { roomId, email } = payload || {};
//     if (!roomId) return;

//     const room = activeRooms.get(roomId) || null;
//     if (!room || room.status !== "active") {
//       if (typeof callback === "function") {
//         callback({ exists: false, room: null });
//       }
//       socket.emit("room_ended", { roomId, status: "left" });
//       return;
//     }

//     const emailKey = email ? bindUserSocket(email, socket) : null;
//     const callerKey = String(room.caller || "").toLowerCase();
//     const calleeKey = String(room.callee || "").toLowerCase();

//     // Section H: Reject if user does not belong to this active room
//     if (emailKey && emailKey !== callerKey && emailKey !== calleeKey) {
//       if (typeof callback === "function") {
//         callback({ exists: false, room: null });
//       }
//       return;
//     }

//     const now = Date.now();
//     socket.join(roomId);
//     if (emailKey) {
//       removeFromWaitingQueue(emailKey, "joined_active_room", false);
//       userToRoom.set(emailKey, roomId);
//       if (emailKey === callerKey) {
//         room.callerEnteredInCall = true;
//         room.callerLastHeartbeat = now;
//       }
//       if (emailKey === calleeKey) {
//         room.calleeEnteredInCall = true;
//         room.calleeLastHeartbeat = now;
//       }
//       room.enteredInCall = Boolean(
//         room.callerEnteredInCall && room.calleeEnteredInCall
//       );
//     }
//     room.lastHeartbeat = now;

//     if (typeof callback === "function") {
//       callback({ exists: true, room });
//     }

//     socket.emit("room_snapshot", room);

//     // Replay buffered WebRTC signaling for instant connection
//     if (emailKey === calleeKey && room.offer) {
//       socket.emit("webrtc_offer", { roomId, offer: room.offer });
//     }
//     if (emailKey === calleeKey && room.callerCandidates.length > 0) {
//       room.callerCandidates.forEach((candidate) => {
//         socket.emit("webrtc_ice_candidate", {
//           roomId,
//           role: "caller",
//           candidate,
//         });
//       });
//     }
//     if (emailKey === callerKey && room.answer) {
//       socket.emit("webrtc_answer", { roomId, answer: room.answer });
//     }
//     if (emailKey === callerKey && room.calleeCandidates.length > 0) {
//       room.calleeCandidates.forEach((candidate) => {
//         socket.emit("webrtc_ice_candidate", {
//           roomId,
//           role: "callee",
//           candidate,
//         });
//       });
//     }
//   });

//   socket.on("room_update", (payload) => {
//     const { roomId, updates } = payload || {};
//     if (!roomId || !updates) return;

//     const valid = validateSignalingParticipant(
//       roomId,
//       socket,
//       updates?.endedBy
//     );
//     if (!valid) return;

//     const { room } = valid;
//     Object.assign(room, updates, { lastHeartbeat: Date.now() });
//     activeRooms.set(roomId, room);

//     io.to(roomId).emit("room_snapshot", room);

//     if (
//       updates.status &&
//       ["ended", "next", "left", "disconnected", "background"].includes(
//         String(updates.status).toLowerCase()
//       )
//     ) {
//       destroyRoomAndNotifyPartner(
//         roomId,
//         updates.endedBy || valid.senderKey,
//         updates.status
//       );
//     }
//   });

//   socket.on("webrtc_offer", (payload) => {
//     const { roomId, offer } = payload || {};
//     if (!roomId || !offer) return;

//     const valid = validateSignalingParticipant(roomId, socket);
//     if (!valid) return;

//     valid.room.offer = offer;
//     if (valid.recipientSocketId) {
//       io.to(valid.recipientSocketId).emit("webrtc_offer", { roomId, offer });
//     }
//     logEvent("WEBRTC_OFFER", `📡 Offer forwarded in room ${roomId}`);
//   });

//   socket.on("webrtc_answer", (payload) => {
//     const { roomId, answer } = payload || {};
//     if (!roomId || !answer) return;

//     const valid = validateSignalingParticipant(roomId, socket);
//     if (!valid) return;

//     valid.room.answer = answer;
//     if (valid.recipientSocketId) {
//       io.to(valid.recipientSocketId).emit("webrtc_answer", { roomId, answer });
//     }
//     logEvent(
//       "WEBRTC_ANSWER",
//       `✅ Answer forwarded in room ${roomId} — P2P Handshake Complete`
//     );
//   });

//   socket.on("webrtc_ice_candidate", (payload) => {
//     const { roomId, role, candidate } = payload || {};
//     if (!roomId || !candidate) return;

//     const valid = validateSignalingParticipant(roomId, socket);
//     if (!valid) return;

//     if (valid.isCaller) {
//       valid.room.callerCandidates.push(candidate);
//     } else {
//       valid.room.calleeCandidates.push(candidate);
//     }

//     if (valid.recipientSocketId) {
//       io.to(valid.recipientSocketId).emit("webrtc_ice_candidate", {
//         roomId,
//         role: valid.isCaller ? "caller" : "callee",
//         candidate,
//       });
//     }
//   });

//   socket.on("webrtc_ice_restart", (payload) => {
//     const { roomId, iceRestartRequest, iceRestartOffer, iceRestartAnswer } =
//       payload || {};
//     if (!roomId) return;

//     const valid = validateSignalingParticipant(roomId, socket);
//     if (!valid) return;

//     if (iceRestartRequest !== undefined)
//       valid.room.iceRestartRequest = iceRestartRequest;
//     if (iceRestartOffer !== undefined)
//       valid.room.iceRestartOffer = iceRestartOffer;
//     if (iceRestartAnswer !== undefined)
//       valid.room.iceRestartAnswer = iceRestartAnswer;

//     if (valid.recipientSocketId) {
//       io.to(valid.recipientSocketId).emit("webrtc_ice_restart", payload);
//     }
//   });

//   socket.on("room_heartbeat", (payload) => {
//     const { roomId, email } = payload || {};
//     if (!roomId) return;
//     if (!activeRooms.has(roomId)) {
//       socket.emit("room_ended", {
//         roomId,
//         status: "disconnected",
//         endedReason: "disconnected",
//       });
//       return;
//     }
//     validateSignalingParticipant(roomId, socket, email);
//   });

//   // 7. EXPLICIT CALL & QUEUE TERMINATION EVENTS (END, NEXT, BACKGROUND, INTERNET LOST)
//   const handleExplicitExit = (defaultReason) => (payload) => {
//     const email =
//       (typeof payload === "object" && payload?.email) ||
//       socketToUser.get(socket.id);
//     const emailKey = email ? String(email).trim().toLowerCase() : null;

//     if (emailKey) {
//       nextUserGeneration(emailKey);
//       removeFromWaitingQueue(emailKey, defaultReason, true);
//     }

//     const roomId =
//       typeof payload === "string"
//         ? payload
//         : payload?.roomId || (emailKey ? userToRoom.get(emailKey) : null);

//     if (roomId && activeRooms.has(roomId)) {
//       const reason =
//         (typeof payload === "object" && (payload?.reason || payload?.status)) ||
//         defaultReason;
//       logEvent(
//         "EXPLICIT_EXIT",
//         `🚪 ${email || socket.id} terminated room ${roomId} (${reason})`
//       );
//       destroyRoomAndNotifyPartner(roomId, email || emailKey, reason);
//     }
//   };

//   socket.on("leave_room", handleExplicitExit("ended"));
//   socket.on("videoend", handleExplicitExit("ended"));
//   socket.on("videonext", handleExplicitExit("next"));
//   socket.on("videobackground", handleExplicitExit("background"));
//   socket.on("checkInternet", handleExplicitExit("disconnected"));

//   // 8. SOCKET DISCONNECT (FORCE-CLOSE & NETWORK LOSS DETECTION — SECTIONS C & D.4/D.5)
//   socket.on("disconnect", (disconnectReason) => {
//     const emailKey = socketToUser.get(socket.id);
//     if (!emailKey) return;

//     socketToUser.delete(socket.id);
//     if (userToSocket.get(emailKey) !== socket.id) {
//       return;
//     }
//     userToSocket.delete(emailKey);

//     // 1. If waiting in matchmaking queue -> remove immediately at 0ms
//     removeFromWaitingQueue(emailKey, `socket_disconnect:${disconnectReason}`, true);

//     // 2. If in a room -> start disconnect detection timer
//     const activeRoomId = userToRoom.get(emailKey);
//     if (!activeRoomId || !activeRooms.has(activeRoomId)) return;

//     const room = activeRooms.get(activeRoomId);
//     const isProtected = (userProtectedUntil.get(emailKey) || 0) > Date.now();

//     // If partner disconnected during the 2s match-found transition hold, terminate within 350ms
//     // so the other user is never pushed into an empty InCallScreen!
//     const graceMs = isProtected
//       ? PROTECTED_DIALOG_GRACE_MS
//       : room.enteredInCall
//       ? ACTIVE_CALL_DISCONNECT_TIMEOUT_MS
//       : 350;

//     clearDisconnectTimer(emailKey);
//     const timer = setTimeout(() => {
//       disconnectTimers.delete(emailKey);
//       const currentSocketId = userToSocket.get(emailKey);
//       const currentSocket = currentSocketId
//         ? io.sockets.sockets.get(currentSocketId)
//         : null;

//       if (!currentSocket || !currentSocket.connected) {
//         logEvent(
//           "DISCONNECT_TERMINATED",
//           `💀 ${emailKey} did not reconnect within ${graceMs}ms (${disconnectReason}). Terminating room ${activeRoomId}`
//         );
//         destroyRoomAndNotifyPartner(activeRoomId, emailKey, "disconnected");
//       }
//     }, graceMs);

//     disconnectTimers.set(emailKey, timer);
//   });
// });

// // ============================================================================
// // ⏱️ 1-SECOND REAL-TIME QUEUE & HEARTBEAT LEASE SWEEPER
// // - Enforces 10s matchmaking timeout & 4s queue heartbeat lease
// // - Enforces active-call heartbeat lease WITHOUT any maximum call duration limit!
// // ============================================================================
// setInterval(() => {
//   const now = Date.now();

//   // 1. Sweep waitingQueue for expired (>10s) or dead-heartbeat (>4s) entries
//   for (const [emailKey, entry] of waitingQueue.entries()) {
//     const sock = io.sockets.sockets.get(entry.socketId);
//     const isSocketDead = !sock || !sock.connected;
//     const isPingExpired = now - entry.lastPing > QUEUE_HEARTBEAT_EXPIRY_MS;
//     const isTimeExpired = now - entry.joinedAt >= QUEUE_MAX_WAIT_MS;

//     if (isSocketDead || isPingExpired || isTimeExpired) {
//       const reason = isSocketDead
//         ? "socket_dead"
//         : isPingExpired
//         ? "heartbeat_expired"
//         : "10s_timeout";
//       const expiredAttemptId = entry.attemptId;
//       removeFromWaitingQueue(emailKey, reason, true);

//       if (isTimeExpired && sock && sock.connected) {
//         sock.emit("queue_expired_10s", {
//           email: entry.email,
//           attemptId: expiredAttemptId,
//           timestamp: now,
//         });
//       }
//     }
//   }

//   // 2. Sweep activeRooms ONLY for transition-hold abandonment or dead-heartbeat lease
//   // (Active calls have UNLIMITED duration as long as heartbeats/packets arrive!)
//   for (const [roomId, room] of activeRooms.entries()) {
//     if (!room.enteredInCall && now - room.createdAtMs > TRANSITION_HOLD_MAX_MS) {
//       logEvent(
//         "HOLD_ABANDONED",
//         `Closing room ${roomId} because transition hold exceeded ${TRANSITION_HOLD_MAX_MS}ms`
//       );
//       destroyRoomAndNotifyPartner(roomId, room.caller, "left");
//       continue;
//     }

//     const callerKey = String(room.caller || "").toLowerCase();
//     const calleeKey = String(room.callee || "").toLowerCase();
//     const callerProtected = (userProtectedUntil.get(callerKey) || 0) > now;
//     const calleeProtected = (userProtectedUntil.get(calleeKey) || 0) > now;

//     if (!callerProtected && !calleeProtected) {
//       const callerSilentMs = now - (room.callerLastHeartbeat || room.createdAtMs);
//       const calleeSilentMs = now - (room.calleeLastHeartbeat || room.createdAtMs);

//       if (callerSilentMs > ACTIVE_CALL_HEARTBEAT_LEASE_MS) {
//         logEvent(
//           "HEARTBEAT_LEASE_EXPIRED",
//           `Caller ${room.caller} heartbeat expired (${callerSilentMs}ms). Closing room ${roomId}`
//         );
//         destroyRoomAndNotifyPartner(roomId, room.caller, "disconnected");
//       } else if (calleeSilentMs > ACTIVE_CALL_HEARTBEAT_LEASE_MS) {
//         logEvent(
//           "HEARTBEAT_LEASE_EXPIRED",
//           `Callee ${room.callee} heartbeat expired (${calleeSilentMs}ms). Closing room ${roomId}`
//         );
//         destroyRoomAndNotifyPartner(roomId, room.callee, "disconnected");
//       }
//     }
//   }
// }, 1000);

// app.get("/", (req, res) => {
//   res.status(200).json({
//     server: "VideoConnectServer",
//     serverInstanceId: SERVER_INSTANCE_ID,
//     status: "online",
//     waitingInQueue: waitingQueue.size,
//     activeRoomsCount: activeRooms.size,
//     uptimeSeconds: Math.floor(process.uptime()),
//   });
// });

// app.get("/health", (req, res) => {
//   res.status(200).send("OK");
// });

// server.listen(PORT, "0.0.0.0", () => {
//   logEvent(
//     "SERVER_START",
//     `🚀 VideoConnectServer (${SERVER_INSTANCE_ID}) running on 0.0.0.0:${PORT}`
//   );
// });


// VideoConnectServer/index.js
// High-resilience Matchmaking + WebRTC Signaling Server (Translate-safe heartbeats & reconnects)
require("dotenv").config();
const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
  maxHttpBufferSize: 1e7,
  pingInterval: 10000, // Tolerates dual-socket WebRTC + Gemini Translate traffic
  pingTimeout: 35000, // Prevents false disconnects during Android WAV/PCM bursts
  transports: ["websocket", "polling"],
});

const PORT = process.env.PORT || 10000;

// ============================================================================
// TIMING & RESILIENCE CONSTANTS
// ============================================================================
const QUEUE_STALE_TIMEOUT_MS = 20000;
const MATCH_HANDSHAKE_TIMEOUT_MS = 18000;
const ACTIVE_CALL_HEARTBEAT_LEASE_MS = 60000; // 60s active call lease
const ACTIVE_CALL_DISCONNECT_GRACE_MS = 25000; // 25s reconnect grace on network/socket blip
const CHECK_INTERNET_GRACE_MS = 6000; // 6s shield against transient Android NetInfo flaps
const AD_PROTECTED_EXTRA_GRACE_MS = 30000; // Extra grace for image picker / permissions / ads
const WATCHER_INTERVAL_MS = 4000;

process.on("uncaughtException", (err) => {
  console.error("⚠️ [UNCAUGHT_EXCEPTION]", err?.message || err);
});
process.on("unhandledRejection", (reason) => {
  console.error("⚠️ [UNHANDLED_REJECTION]", reason?.message || reason);
});

function logServer(tag, msg, meta = null) {
  const ts = new Date().toISOString();
  if (meta) {
    console.log(`[${ts}] [VIDEO:${tag}] ${msg}`, JSON.stringify(meta));
  } else {
    console.log(`[${ts}] [VIDEO:${tag}] ${msg}`);
  }
}

function normEmail(email) {
  return String(email || "").trim().toLowerCase();
}

function normMode(mode) {
  const m = String(mode || "video").trim().toLowerCase();
  return m === "voice" || m === "audio" ? "voice" : "video";
}

function normFilter(val) {
  const s = String(val || "all").trim().toLowerCase();
  if (!s || s === "any" || s === "everyone" || s === "both" || s === "all") {
    return "all";
  }
  return s;
}

function generateRoomId() {
  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  let out = "";
  for (let i = 0; i < 20; i++) {
    out += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  return out;
}

// ============================================================================
// IN-MEMORY STATE
// ============================================================================
const usersByEmail = new Map(); // emailKey -> userSession
const socketToEmail = new Map(); // socket.id -> emailKey
const waitingQueues = {
  video: new Map(), // emailKey -> queueEntry
  voice: new Map(), // emailKey -> queueEntry
};
const rooms = new Map(); // roomId -> roomState
const pendingDisconnectTimers = new Map(); // `${roomId}:${emailKey}` -> timeoutId
const pendingNetLossTimers = new Map(); // `${roomId}:${emailKey}` -> timeoutId

function getUserSession(email) {
  const key = normEmail(email);
  if (!key) return null;
  return usersByEmail.get(key) || null;
}

function upsertUserSession(email, socket, extra = {}) {
  const key = normEmail(email);
  if (!key) return null;

  const existing = usersByEmail.get(key);
  const session = existing || {
    email: String(email).trim(),
    emailKey: key,
    socketId: socket ? socket.id : null,
    uid: null,
    name: "Stranger",
    screen: "Home",
    roomId: null,
    adProtected: false,
    adProtectedUntil: 0,
    lastSeenAt: Date.now(),
  };

  if (socket) {
    session.socketId = socket.id;
    socketToEmail.set(socket.id, key);
  }
  if (extra.uid) session.uid = extra.uid;
  if (extra.name) session.name = extra.name;
  if (extra.screen) session.screen = extra.screen;
  session.lastSeenAt = Date.now();

  usersByEmail.set(key, session);
  return session;
}

function clearPendingTimersForUser(roomId, emailKey) {
  if (!roomId || !emailKey) return;
  const k = `${roomId}:${emailKey}`;
  if (pendingDisconnectTimers.has(k)) {
    clearTimeout(pendingDisconnectTimers.get(k));
    pendingDisconnectTimers.delete(k);
  }
  if (pendingNetLossTimers.has(k)) {
    clearTimeout(pendingNetLossTimers.get(k));
    pendingNetLossTimers.delete(k);
  }
}

function clearAllTimersForRoom(room) {
  if (!room) return;
  clearPendingTimersForUser(room.roomId, room.callerKey);
  clearPendingTimersForUser(room.roomId, room.calleeKey);
}

function removeFromAllQueues(emailKey) {
  if (!emailKey) return;
  waitingQueues.video.delete(emailKey);
  waitingQueues.voice.delete(emailKey);
}

function broadcastOnlineCount() {
  const totalOnline = usersByEmail.size;
  const videoSearching = waitingQueues.video.size;
  const voiceSearching = waitingQueues.voice.size;
  io.emit("online_count", {
    total: totalOnline,
    online: totalOnline,
    videoQueue: videoSearching,
    voiceQueue: voiceSearching,
    activeRooms: rooms.size,
    timestamp: Date.now(),
  });
}

function buildRoomSnapshot(room) {
  if (!room) return null;
  return {
    roomId: room.roomId,
    mode: room.mode,
    status: room.status,
    caller: room.caller,
    callee: room.callee,
    callerUid: room.callerUid,
    calleeUid: room.calleeUid,
    callerName: room.callerName,
    calleeName: room.calleeName,
    callerCountry: room.callerCountry,
    calleeCountry: room.calleeCountry,
    callerTimeZone: room.callerTimeZone,
    calleeTimeZone: room.calleeTimeZone,
    callerIsVip: room.callerIsVip,
    calleeIsVip: room.calleeIsVip,
    callerQuality: room.callerQuality,
    calleeQuality: room.calleeQuality,
    callerMuted: room.callerMuted,
    calleeMuted: room.calleeMuted,
    callerVideoOff: room.callerVideoOff,
    calleeVideoOff: room.calleeVideoOff,
    callerFilter: room.callerFilter,
    calleeFilter: room.calleeFilter,
    callerPrivacy: room.callerPrivacy,
    calleePrivacy: room.calleePrivacy,
    offer: room.offer,
    answer: room.answer,
    callerCandidates: room.callerCandidates,
    calleeCandidates: room.calleeCandidates,
    iceRestartOffer: room.iceRestartOffer,
    iceRestartAnswer: room.iceRestartAnswer,
    iceRestartRequest: room.iceRestartRequest,
    lastGift: room.lastGift,
    lastVoiceTranslatePacket: room.lastVoiceTranslatePacket,
    createdAt: room.createdAt,
    updatedAt: room.updatedAt,
  };
}

function emitToUserOrRoom(room, targetKey, eventName, payload) {
  const user = usersByEmail.get(targetKey);
  if (user?.socketId) {
    io.to(user.socketId).emit(eventName, payload);
  } else if (room?.roomId) {
    io.to(room.roomId).emit(eventName, payload);
  }
}

function rebindParticipantToRoom(room, emailKey, socket) {
  if (!room || !emailKey) return;
  const now = Date.now();
  clearPendingTimersForUser(room.roomId, emailKey);

  if (room.callerKey === emailKey) {
    room.callerLastHeartbeat = now;
    if (socket) room.callerSocketId = socket.id;
  } else if (room.calleeKey === emailKey) {
    room.calleeLastHeartbeat = now;
    if (socket) room.calleeSocketId = socket.id;
  }

  const u = usersByEmail.get(emailKey);
  if (u) {
    u.roomId = room.roomId;
    u.lastSeenAt = now;
    if (socket) u.socketId = socket.id;
  }

  if (socket) {
    socket.join(room.roomId);
  }
}

// ============================================================================
// IDEMPOTENT ROOM TEARDOWN & PARTNER NOTIFICATION
// ============================================================================
function destroyRoomAndNotifyPartner(
  roomId,
  initiatorEmail,
  reason = "ended",
  detailTag = ""
) {
  const room = rooms.get(roomId);
  if (!room || room.destroyed) return;

  room.destroyed = true;
  clearAllTimersForRoom(room);
  rooms.delete(roomId);

  const initiatorKey = normEmail(initiatorEmail);
  const cleanReason = String(reason || "ended").toLowerCase();

  logServer(
    "ROOM_TEARDOWN",
    `❌ room=${roomId} reason=${cleanReason} by=${initiatorKey || "server"} ${
      detailTag ? `(${detailTag})` : ""
    }`
  );

  // Release roomId references on both users
  [room.callerKey, room.calleeKey].forEach((k) => {
    const u = usersByEmail.get(k);
    if (u && u.roomId === roomId) {
      u.roomId = null;
    }
  });

  // Determine alert copy for the remaining partner
  let title = "User Has Left";
  let message = "The user has ended the call";
  if (cleanReason === "next") {
    title = "Stranger left";
    message = "User is looking for someone else";
  } else if (
    cleanReason === "disconnected" ||
    cleanReason === "server_restarted"
  ) {
    title = "Connection Lost ⚠️";
    message = "User has lost the connection";
  } else if (cleanReason === "background") {
    title = "User Has Left";
    message = "The user left the app";
  }

  const partnerKeys = [room.callerKey, room.calleeKey].filter(
    (k) => k && k !== initiatorKey
  );

  const endPayload = {
    roomId,
    status: cleanReason,
    endedReason: cleanReason,
    endedBy: initiatorEmail || "",
    title,
    message,
    timestamp: Date.now(),
  };

  for (const pKey of partnerKeys) {
    const pUser = usersByEmail.get(pKey);
    const targetSocketId =
      pUser?.socketId ||
      (pKey === room.callerKey ? room.callerSocketId : room.calleeSocketId);

    if (targetSocketId) {
      io.to(targetSocketId).emit("room_ended", endPayload);
      io.to(targetSocketId).emit("call_alert", endPayload);
    }
  }

  // Force sockets out of the dead room channel
  try {
    io.in(roomId).socketsLeave(roomId);
  } catch (e) {}

  broadcastOnlineCount();
}

// ============================================================================
// MATCHMAKING ENGINE (VIDEO & VOICE SEPARATE QUEUES)
// ============================================================================
function areEntriesCompatible(a, b) {
  if (!a || !b) return false;
  if (a.emailKey === b.emailKey) return false;

  // Avoid immediately re-matching the exact same partner if requested
  if (a.lastPartnerKey && a.lastPartnerKey === b.emailKey && Date.now() - a.joinedAt < 6000) {
    return false;
  }
  if (b.lastPartnerKey && b.lastPartnerKey === a.emailKey && Date.now() - b.joinedAt < 6000) {
    return false;
  }

  // Gender preference checks
  const aPrefGender = normFilter(a.preferredGender);
  const bPrefGender = normFilter(b.preferredGender);
  const aGender = normFilter(a.gender);
  const bGender = normFilter(b.gender);

  if (aPrefGender !== "all" && bGender !== "all" && aPrefGender !== bGender) {
    return false;
  }
  if (bPrefGender !== "all" && aGender !== "all" && bPrefGender !== aGender) {
    return false;
  }

  // Country preference checks
  const aPrefCountry = normFilter(a.preferredCountry);
  const bPrefCountry = normFilter(b.preferredCountry);
  const aCountry = normFilter(a.country);
  const bCountry = normFilter(b.country);

  if (
    aPrefCountry !== "all" &&
    aPrefCountry !== "global" &&
    bCountry !== "all" &&
    aPrefCountry !== bCountry
  ) {
    return false;
  }
  if (
    bPrefCountry !== "all" &&
    bPrefCountry !== "global" &&
    aCountry !== "all" &&
    bPrefCountry !== aCountry
  ) {
    return false;
  }

  // Age range checks (optional)
  if (a.minAge && b.age && Number(b.age) < Number(a.minAge)) return false;
  if (a.maxAge && b.age && Number(b.age) > Number(a.maxAge)) return false;
  if (b.minAge && a.age && Number(a.age) < Number(b.minAge)) return false;
  if (b.maxAge && a.age && Number(a.age) > Number(b.maxAge)) return false;

  // Daily opposite-gender limit check (if provided by client)
  const isOpposite =
    aGender !== "all" && bGender !== "all" && aGender !== bGender;
  if (isOpposite) {
    if (a.oppositeGenderBlocked) return false;
    if (b.oppositeGenderBlocked) return false;
  }

  return true;
}

function tryMatchQueue(mode = "video") {
  const queue = waitingQueues[normMode(mode)];
  if (!queue || queue.size < 2) return;

  const entries = Array.from(queue.values()).sort(
    (x, y) => x.joinedAt - y.joinedAt
  );
  const matchedKeys = new Set();

  for (let i = 0; i < entries.length; i++) {
    const callerEntry = entries[i];
    if (matchedKeys.has(callerEntry.emailKey)) continue;

    const callerSocket = io.sockets.sockets.get(callerEntry.socketId);
    if (!callerSocket || !callerSocket.connected) {
      queue.delete(callerEntry.emailKey);
      continue;
    }

    for (let j = i + 1; j < entries.length; j++) {
      const calleeEntry = entries[j];
      if (matchedKeys.has(calleeEntry.emailKey)) continue;

      const calleeSocket = io.sockets.sockets.get(calleeEntry.socketId);
      if (!calleeSocket || !calleeSocket.connected) {
        queue.delete(calleeEntry.emailKey);
        continue;
      }

      if (!areEntriesCompatible(callerEntry, calleeEntry)) continue;

      matchedKeys.add(callerEntry.emailKey);
      matchedKeys.add(calleeEntry.emailKey);
      queue.delete(callerEntry.emailKey);
      queue.delete(calleeEntry.emailKey);

      const roomId = generateRoomId();
      const attemptId = `att_${Date.now()}_${Math.random()
        .toString(36)
        .slice(2, 6)}`;
      const now = Date.now();

      const room = {
        roomId,
        attemptId,
        mode: normMode(mode),
        status: "matched",
        destroyed: false,
        caller: callerEntry.email,
        callee: calleeEntry.email,
        callerKey: callerEntry.emailKey,
        calleeKey: calleeEntry.emailKey,
        callerSocketId: callerEntry.socketId,
        calleeSocketId: calleeEntry.socketId,
        callerUid: callerEntry.uid || null,
        calleeUid: calleeEntry.uid || null,
        callerName: callerEntry.name || "Stranger",
        calleeName: calleeEntry.name || "Stranger",
        callerCountry: callerEntry.country || "INDIA",
        calleeCountry: calleeEntry.country || "INDIA",
        callerTimeZone: callerEntry.timeZone || "Asia/Kolkata",
        calleeTimeZone: calleeEntry.timeZone || "Asia/Kolkata",
        callerIsVip: Boolean(callerEntry.isVip),
        calleeIsVip: Boolean(calleeEntry.isVip),
        callerQuality: "240 kbps • 360p",
        calleeQuality: "240 kbps • 360p",
        callerMuted: false,
        calleeMuted: false,
        callerVideoOff: false,
        calleeVideoOff: false,
        callerFilter: 0,
        calleeFilter: 0,
        callerPrivacy: false,
        calleePrivacy: false,
        callerEntered: false,
        calleeEntered: false,
        callerLastHeartbeat: now,
        calleeLastHeartbeat: now,
        offer: null,
        answer: null,
        callerCandidates: [],
        calleeCandidates: [],
        iceRestartOffer: null,
        iceRestartAnswer: null,
        iceRestartRequest: null,
        lastGift: null,
        lastVoiceTranslatePacket: null,
        createdAt: now,
        updatedAt: now,
      };

      rooms.set(roomId, room);
      callerSocket.join(roomId);
      calleeSocket.join(roomId);

      const uCaller = usersByEmail.get(callerEntry.emailKey);
      if (uCaller) uCaller.roomId = roomId;
      const uCallee = usersByEmail.get(calleeEntry.emailKey);
      if (uCallee) uCallee.roomId = roomId;

      const initialRoomData = buildRoomSnapshot(room);

      const callerPayload = {
        roomId,
        attemptId,
        mode: room.mode,
        role: "caller",
        partnerEmail: calleeEntry.email,
        partnerProfile: {
          email: calleeEntry.email,
          uid: calleeEntry.uid || null,
          name: calleeEntry.name || "Stranger",
          gender: calleeEntry.gender || "",
          age: calleeEntry.age || null,
          country: calleeEntry.country || "INDIA",
          timeZone: calleeEntry.timeZone || "Asia/Kolkata",
          isVip: Boolean(calleeEntry.isVip),
        },
        initialRoomData,
      };

      const calleePayload = {
        roomId,
        attemptId,
        mode: room.mode,
        role: "callee",
        partnerEmail: callerEntry.email,
        partnerProfile: {
          email: callerEntry.email,
          uid: callerEntry.uid || null,
          name: callerEntry.name || "Stranger",
          gender: callerEntry.gender || "",
          age: callerEntry.age || null,
          country: callerEntry.country || "INDIA",
          timeZone: callerEntry.timeZone || "Asia/Kolkata",
          isVip: Boolean(callerEntry.isVip),
        },
        initialRoomData,
      };

      // Emit both match_established_sync and match_found for full client compatibility
      callerSocket.emit("match_established_sync", callerPayload);
      callerSocket.emit("match_found", callerPayload);

      calleeSocket.emit("match_established_sync", calleePayload);
      calleeSocket.emit("match_found", calleePayload);

      logServer(
        "MATCH",
        `✅ Matched (${room.mode}) room=${roomId}: ${callerEntry.email} <-> ${calleeEntry.email}`
      );
      broadcastOnlineCount();
      break;
    }
  }
}

// ============================================================================
// SOCKET.IO CONNECTION HANDLERS
// ============================================================================
io.on("connection", (socket) => {
  logServer("CONNECT", `Socket connected: ${socket.id}`);

  // 1. REGISTER / REBIND USER
  socket.on("register_user", (payload = {}, ack) => {
    const email = payload?.email || payload?.userEmail;
    if (!email) {
      if (typeof ack === "function") ack({ ok: false });
      return;
    }

    const session = upsertUserSession(email, socket, {
      uid: payload.uid,
      name: payload.name,
      screen: payload.screen,
    });

    // Immediately re-attach if this user is currently inside an active call room
    const activeRoomId = payload.roomId || session?.roomId;
    if (activeRoomId && rooms.has(activeRoomId)) {
      const room = rooms.get(activeRoomId);
      if (
        room.callerKey === session.emailKey ||
        room.calleeKey === session.emailKey
      ) {
        rebindParticipantToRoom(room, session.emailKey, socket);
        socket.emit("room_snapshot", buildRoomSnapshot(room));
      }
    }

    broadcastOnlineCount();
    if (typeof ack === "function") {
      ack({ ok: true, socketId: socket.id, roomId: session?.roomId || null });
    }
  });

  // 2. SCREEN TRACKING
  socket.on("set_screen", (payload = {}) => {
    const emailKey =
      normEmail(payload?.email) || socketToEmail.get(socket.id) || "";
    const u = usersByEmail.get(emailKey);
    if (u) {
      u.screen = String(payload?.screen || u.screen || "Home");
      u.lastSeenAt = Date.now();
    }
  });

  // 3. AD / GALLERY / PERMISSION PROTECTION FLAG
  socket.on("ad_status", (payload = {}) => {
    const emailKey =
      normEmail(payload?.email) || socketToEmail.get(socket.id) || "";
    const u = usersByEmail.get(emailKey);
    const isActive = Boolean(payload?.isActive);
    if (u) {
      u.adProtected = isActive;
      u.adProtectedUntil = isActive
        ? Date.now() + AD_PROTECTED_EXTRA_GRACE_MS
        : Date.now() + 5000;
      u.lastSeenAt = Date.now();
    }
    const rId = payload?.roomId || u?.roomId;
    if (rId && rooms.has(rId)) {
      const room = rooms.get(rId);
      rebindParticipantToRoom(room, emailKey, socket);
    }
  });

  // 4. MATCHMAKING QUEUE JOIN / PING / LEAVE
  socket.on("queue_join", (payload = {}, ack) => {
    const email = payload?.email;
    if (!email) {
      if (typeof ack === "function") ack({ ok: false, error: "Missing email" });
      return;
    }

    const session = upsertUserSession(email, socket, {
      uid: payload.uid,
      name: payload.name,
      screen: payload.screen || "RandomConnecting",
    });

    const mode = normMode(payload.mode || payload.callMode || payload.type);
    removeFromAllQueues(session.emailKey);

    // If user had a stale room, clean it before joining queue
    if (session.roomId && rooms.has(session.roomId)) {
      destroyRoomAndNotifyPartner(
        session.roomId,
        session.email,
        "next",
        "rejoined_queue"
      );
    }

    const entry = {
      email: session.email,
      emailKey: session.emailKey,
      socketId: socket.id,
      uid: payload.uid || session.uid || null,
      name: payload.name || session.name || "Stranger",
      gender: payload.gender || "all",
      age: payload.age || null,
      country: payload.country || payload.location || "INDIA",
      timeZone: payload.timeZone || "Asia/Kolkata",
      isVip: Boolean(payload.isVip),
      preferredGender:
        payload.preferredGender || payload.filterGender || "all",
      preferredCountry:
        payload.preferredCountry || payload.filterCountry || "all",
      minAge: payload.minAge || null,
      maxAge: payload.maxAge || null,
      oppositeGenderBlocked: Boolean(payload.oppositeGenderBlocked),
      lastPartnerKey: normEmail(payload.lastPartnerEmail),
      joinedAt: Date.now(),
      lastPingAt: Date.now(),
    };

    waitingQueues[mode].set(session.emailKey, entry);
    broadcastOnlineCount();

    if (typeof ack === "function") ack({ ok: true, mode });
    tryMatchQueue(mode);
  });

  socket.on("queue_ping", (payload = {}) => {
    const emailKey =
      normEmail(payload?.email) || socketToEmail.get(socket.id) || "";
    const mode = normMode(payload?.mode || payload?.callMode || payload?.type);
    const entry =
      waitingQueues[mode].get(emailKey) ||
      waitingQueues.video.get(emailKey) ||
      waitingQueues.voice.get(emailKey);

    if (entry) {
      entry.lastPingAt = Date.now();
      entry.socketId = socket.id;
      tryMatchQueue(waitingQueues.voice.has(emailKey) ? "voice" : "video");
    }
  });

  socket.on("queue_leave", (payload = {}) => {
    const emailKey =
      normEmail(payload?.email) || socketToEmail.get(socket.id) || "";
    removeFromAllQueues(emailKey);
    broadcastOnlineCount();
  });

  // 5. CALL ENTRY & ROOM JOIN / RECONNECT
  socket.on("entered_incall", (payload = {}) => {
    const roomId = payload?.roomId;
    const email = payload?.email;
    const emailKey = normEmail(email) || socketToEmail.get(socket.id) || "";
    if (!roomId || !emailKey) return;

    upsertUserSession(email || emailKey, socket, { screen: "InCallScreen" });
    const room = rooms.get(roomId);
    if (!room) return;

    rebindParticipantToRoom(room, emailKey, socket);
    if (room.callerKey === emailKey) room.callerEntered = true;
    if (room.calleeKey === emailKey) room.calleeEntered = true;
    if (room.callerEntered && room.calleeEntered) {
      room.status = "active";
    }
    room.updatedAt = Date.now();
  });

  socket.on("room_established", (payload = {}) => {
    const roomId = payload?.roomId;
    const email = payload?.email;
    const emailKey = normEmail(email) || socketToEmail.get(socket.id) || "";
    if (!roomId || !emailKey) return;

    const room = rooms.get(roomId);
    if (!room) return;

    room.status = "active";
    room.updatedAt = Date.now();
    rebindParticipantToRoom(room, emailKey, socket);
  });

  socket.on("join_room", (payload = {}, ack) => {
    const roomId = payload?.roomId;
    const email = payload?.email;
    const emailKey = normEmail(email) || socketToEmail.get(socket.id) || "";

    if (!roomId || !rooms.has(roomId)) {
      if (typeof ack === "function") ack({ exists: false, room: null });
      return;
    }

    const room = rooms.get(roomId);
    if (emailKey) {
      upsertUserSession(email || emailKey, socket);
      rebindParticipantToRoom(room, emailKey, socket);
    } else {
      socket.join(roomId);
    }

    const snapshot = buildRoomSnapshot(room);
    if (typeof ack === "function") {
      ack({ exists: true, room: snapshot });
    }
    socket.emit("room_snapshot", snapshot);
  });

  // 6. HEARTBEAT LEASE RENEWAL (CANCELS PENDING NET/DISCONNECT TIMERS)
  socket.on("room_heartbeat", (payload = {}) => {
    const roomId = payload?.roomId;
    const email = payload?.email;
    const emailKey = normEmail(email) || socketToEmail.get(socket.id) || "";
    if (!roomId || !emailKey) return;

    const room = rooms.get(roomId);
    if (!room || room.destroyed) return;

    if (room.callerKey === emailKey || room.calleeKey === emailKey) {
      upsertUserSession(email || emailKey, socket);
      rebindParticipantToRoom(room, emailKey, socket);
    }
  });

  // 7. ROOM METADATA & TRANSLATE PACKET SYNC
  socket.on("room_update", (payload = {}) => {
    const roomId = payload?.roomId;
    const updates = payload?.updates;
    if (!roomId || !updates || typeof updates !== "object") return;

    const room = rooms.get(roomId);
    if (!room || room.destroyed) return;

    const emailKey = socketToEmail.get(socket.id) || "";
    if (emailKey) rebindParticipantToRoom(room, emailKey, socket);

    const allowedKeys = [
      "callerCountry",
      "calleeCountry",
      "callerQuality",
      "calleeQuality",
      "callerName",
      "calleeName",
      "callerTimeZone",
      "calleeTimeZone",
      "callerMuted",
      "calleeMuted",
      "callerVideoOff",
      "calleeVideoOff",
      "callerFilter",
      "calleeFilter",
      "callerPrivacy",
      "calleePrivacy",
      "lastGift",
      "lastVoiceTranslatePacket",
    ];

    for (const k of allowedKeys) {
      if (updates[k] !== undefined) {
        room[k] = updates[k];
      }
    }
    room.updatedAt = Date.now();

    io.to(roomId).emit("room_snapshot", buildRoomSnapshot(room));
  });

  // 8. WEBRTC SIGNALING (OFFER, ANSWER, ICE CANDIDATES, SEAMLESS ICE RESTART)
  socket.on("webrtc_offer", (payload = {}) => {
    const { roomId, offer } = payload;
    if (!roomId || !offer) return;
    const room = rooms.get(roomId);
    if (!room || room.destroyed) return;

    const emailKey = socketToEmail.get(socket.id) || "";
    if (emailKey) rebindParticipantToRoom(room, emailKey, socket);

    room.offer = offer;
    room.updatedAt = Date.now();
    socket.to(roomId).emit("webrtc_offer", { roomId, offer });
  });

  socket.on("webrtc_answer", (payload = {}) => {
    const { roomId, answer } = payload;
    if (!roomId || !answer) return;
    const room = rooms.get(roomId);
    if (!room || room.destroyed) return;

    const emailKey = socketToEmail.get(socket.id) || "";
    if (emailKey) rebindParticipantToRoom(room, emailKey, socket);

    room.answer = answer;
    room.status = "active";
    room.updatedAt = Date.now();
    socket.to(roomId).emit("webrtc_answer", { roomId, answer });
  });

  socket.on("webrtc_ice_candidate", (payload = {}) => {
    const { roomId, role, candidate } = payload;
    if (!roomId || !candidate) return;
    const room = rooms.get(roomId);
    if (!room || room.destroyed) return;

    const emailKey = socketToEmail.get(socket.id) || "";
    if (emailKey) rebindParticipantToRoom(room, emailKey, socket);

    const isCaller = String(role || "").toLowerCase() === "caller";
    const list = isCaller ? room.callerCandidates : room.calleeCandidates;
    if (list.length < 40) list.push(candidate);

    socket.to(roomId).emit("webrtc_ice_candidate", {
      roomId,
      role,
      candidate,
    });
  });

  socket.on("webrtc_ice_restart", (payload = {}) => {
    const { roomId, iceRestartOffer, iceRestartAnswer, iceRestartRequest } =
      payload;
    if (!roomId) return;
    const room = rooms.get(roomId);
    if (!room || room.destroyed) return;

    const emailKey = socketToEmail.get(socket.id) || "";
    if (emailKey) rebindParticipantToRoom(room, emailKey, socket);

    if (iceRestartOffer) room.iceRestartOffer = iceRestartOffer;
    if (iceRestartAnswer) room.iceRestartAnswer = iceRestartAnswer;
    if (iceRestartRequest) room.iceRestartRequest = iceRestartRequest;
    room.updatedAt = Date.now();

    socket.to(roomId).emit("webrtc_ice_restart", {
      roomId,
      iceRestartOffer,
      iceRestartAnswer,
      iceRestartRequest,
    });
  });

  // 9. EXPLICIT CALL EXIT EVENTS
  const handleExplicitExit = (payload = {}, fallbackReason = "ended") => {
    const roomId = payload?.roomId;
    const email = payload?.email || socketToEmail.get(socket.id) || "";
    const reason = payload?.reason || payload?.status || fallbackReason;
    if (!roomId) return;
    destroyRoomAndNotifyPartner(roomId, email, reason, `event:${fallbackReason}`);
  };

  socket.on("leave_room", (p) => handleExplicitExit(p, "ended"));
  socket.on("videoend", (p) => handleExplicitExit(p, "ended"));
  socket.on("videonext", (p) => handleExplicitExit(p, "next"));
  socket.on("videobackground", (p) => handleExplicitExit(p, "background"));

  // 10. PROTECTED checkInternet (6-SECOND LIVE-HEARTBEAT SHIELD AGAINST NETINFO FLAPS)
  socket.on("checkInternet", (payload = {}) => {
    const roomId = payload?.roomId;
    const email = payload?.email || socketToEmail.get(socket.id) || "";
    const emailKey = normEmail(email);
    if (!roomId || !emailKey) return;

    const room = rooms.get(roomId);
    if (!room || room.destroyed) return;

    const key = `${roomId}:${emailKey}`;
    if (pendingNetLossTimers.has(key)) return;

    logServer(
      "CHECK_INTERNET_GRACE",
      `⏳ Waiting ${CHECK_INTERNET_GRACE_MS}ms for heartbeat from ${emailKey} in ${roomId}`
    );

    const timer = setTimeout(() => {
      pendingNetLossTimers.delete(key);
      const currentRoom = rooms.get(roomId);
      if (!currentRoom || currentRoom.destroyed) return;

      const lastHb =
        currentRoom.callerKey === emailKey
          ? currentRoom.callerLastHeartbeat
          : currentRoom.calleeLastHeartbeat;

      // If a fresh heartbeat arrived during the grace window, stay connected!
      if (Date.now() - (lastHb || 0) < CHECK_INTERNET_GRACE_MS - 500) {
        logServer(
          "CHECK_INTERNET_CANCELLED",
          `✅ Fresh heartbeat saved call for ${emailKey} in ${roomId}`
        );
        return;
      }

      destroyRoomAndNotifyPartner(
        roomId,
        email,
        "disconnected",
        "checkInternet_expired"
      );
    }, CHECK_INTERNET_GRACE_MS);

    pendingNetLossTimers.set(key, timer);
  });

  // 11. SOCKET DISCONNECT WITH 25-SECOND ACTIVE-CALL RECONNECT GRACE
  socket.on("disconnect", (disconnectReason) => {
    const emailKey = socketToEmail.get(socket.id);
    socketToEmail.delete(socket.id);

    if (!emailKey) return;
    const user = usersByEmail.get(emailKey);

    // Ignore stale disconnects if user already reconnected on a newer socket.id
    if (user && user.socketId && user.socketId !== socket.id) {
      return;
    }

    removeFromAllQueues(emailKey);

    const roomId = user?.roomId;
    if (!roomId || !rooms.has(roomId)) {
      usersByEmail.delete(emailKey);
      broadcastOnlineCount();
      return;
    }

    const room = rooms.get(roomId);
    const key = `${roomId}:${emailKey}`;
    if (pendingDisconnectTimers.has(key)) return;

    const isProtected = Boolean(
      user?.adProtected || Date.now() < (user?.adProtectedUntil || 0)
    );
    const graceMs = isProtected
      ? ACTIVE_CALL_DISCONNECT_GRACE_MS + AD_PROTECTED_EXTRA_GRACE_MS
      : ACTIVE_CALL_DISCONNECT_GRACE_MS;

    logServer(
      "DISCONNECT_GRACE",
      `⏳ Socket dropped (${disconnectReason}) for ${emailKey} in ${roomId}; waiting ${graceMs}ms for reconnect`
    );

    const timer = setTimeout(() => {
      pendingDisconnectTimers.delete(key);
      const currentRoom = rooms.get(roomId);
      if (!currentRoom || currentRoom.destroyed) return;

      const latestUser = usersByEmail.get(emailKey);
      const latestSock = latestUser?.socketId
        ? io.sockets.sockets.get(latestUser.socketId)
        : null;

      if (latestSock && latestSock.connected) {
        rebindParticipantToRoom(currentRoom, emailKey, latestSock);
        return;
      }

      usersByEmail.delete(emailKey);
      destroyRoomAndNotifyPartner(
        roomId,
        latestUser?.email || emailKey,
        "disconnected",
        `disconnect_grace_expired:${disconnectReason}`
      );
    }, graceMs);

    pendingDisconnectTimers.set(key, timer);
  });
});

// ============================================================================
// BACKGROUND HEALTH WATCHER (STALE QUEUES & 60s ACTIVE-CALL HEARTBEAT LEASE)
// ============================================================================
setInterval(() => {
  const now = Date.now();

  // 1. Prune stale queue entries
  let queueChanged = false;
  for (const mode of ["video", "voice"]) {
    for (const [k, entry] of waitingQueues[mode].entries()) {
      const sock = io.sockets.sockets.get(entry.socketId);
      if (
        !sock ||
        !sock.connected ||
        now - (entry.lastPingAt || entry.joinedAt) > QUEUE_STALE_TIMEOUT_MS
      ) {
        waitingQueues[mode].delete(k);
        queueChanged = true;
      }
    }
  }
  if (queueChanged) broadcastOnlineCount();

  // 2. Enforce generous 60s heartbeat lease on active rooms
  for (const [roomId, room] of rooms.entries()) {
    if (room.destroyed) {
      rooms.delete(roomId);
      continue;
    }

    const callerUser = usersByEmail.get(room.callerKey);
    const calleeUser = usersByEmail.get(room.calleeKey);

    const callerProtected = Boolean(
      callerUser?.adProtected || now < (callerUser?.adProtectedUntil || 0)
    );
    const calleeProtected = Boolean(
      calleeUser?.adProtected || now < (calleeUser?.adProtectedUntil || 0)
    );

    const baseLease =
      room.status === "matched"
        ? MATCH_HANDSHAKE_TIMEOUT_MS
        : ACTIVE_CALL_HEARTBEAT_LEASE_MS;

    const callerLease =
      baseLease + (callerProtected ? AD_PROTECTED_EXTRA_GRACE_MS : 0);
    const calleeLease =
      baseLease + (calleeProtected ? AD_PROTECTED_EXTRA_GRACE_MS : 0);

    const callerAge = now - (room.callerLastHeartbeat || room.createdAt);
    const calleeAge = now - (room.calleeLastHeartbeat || room.createdAt);

    if (callerAge > callerLease) {
      destroyRoomAndNotifyPartner(
        roomId,
        room.caller,
        "disconnected",
        `heartbeat_lease_expired:caller_${callerAge}ms`
      );
    } else if (calleeAge > calleeLease) {
      destroyRoomAndNotifyPartner(
        roomId,
        room.callee,
        "disconnected",
        `heartbeat_lease_expired:callee_${calleeAge}ms`
      );
    }
  }
}, WATCHER_INTERVAL_MS);

// ============================================================================
// HEALTH & STATUS ENDPOINTS
// ============================================================================
app.get("/", (req, res) => {
  res.status(200).json({
    server: "VideoConnectServer",
    status: "online",
    pingTimeoutMs: 35000,
    heartbeatLeaseMs: ACTIVE_CALL_HEARTBEAT_LEASE_MS,
    disconnectGraceMs: ACTIVE_CALL_DISCONNECT_GRACE_MS,
    checkInternetGraceMs: CHECK_INTERNET_GRACE_MS,
    onlineUsers: usersByEmail.size,
    videoQueue: waitingQueues.video.size,
    voiceQueue: waitingQueues.voice.size,
    activeRooms: rooms.size,
    uptimeSeconds: Math.floor(process.uptime()),
  });
});

app.get("/health", (req, res) => {
  res.status(200).send("OK");
});

server.listen(PORT, "0.0.0.0", () => {
  logServer(
    "START",
    `🚀 VideoConnectServer running on 0.0.0.0:${PORT} (pingTimeout=35s, lease=60s, grace=25s)`
  );
});