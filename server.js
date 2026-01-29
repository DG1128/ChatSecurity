const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const sqlite3 = require("sqlite3").verbose(); // Added SQLite

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static("public"));

app.get("/admin", (req, res) => {
    res.sendFile(__dirname + "/public/admin.html");
});

// Setup Database
const db = new sqlite3.Database("./chat.db", (err) => {
    if (err) console.error(err);
    else console.log("SQLite connected");
});

db.run(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    roomId TEXT,
    sender TEXT,
    text TEXT,
    time INTEGER
  )
`);

// Re-create users table for schema update (Prototype only)
db.serialize(() => {
    db.run("DROP TABLE IF EXISTS users");
    db.run(`
      CREATE TABLE IF NOT EXISTS users (
        username TEXT PRIMARY KEY,
        password TEXT
      )
    `);

    db.run(`
      CREATE TABLE IF NOT EXISTS contacts (
        owner TEXT,
        contact TEXT,
        roomId TEXT,
        PRIMARY KEY (owner, contact)
      )
    `);

    // Advanced Features Tables
    db.run(`
      CREATE TABLE IF NOT EXISTS pinned (
        owner TEXT,
        contact TEXT,
        PRIMARY KEY (owner, contact)
      )
    `);

    db.run(`
      CREATE TABLE IF NOT EXISTS muted (
        owner TEXT,
        contact TEXT,
        PRIMARY KEY (owner, contact)
      )
    `);

    // Add edited column safely (Prototype way: just ignore error if exists)
    db.run("ALTER TABLE messages ADD COLUMN edited INTEGER DEFAULT 0", (err) => {
        // ignore error if column exists
    });
});

const users = {};
const activeChats = {};
const rooms = {}; // roomId -> { users: [], messages: [], locked: false }
const contacts = {}; // contacts[userId] = [{ id, name, roomId }]
let adminSocketId = null;

function getPrivateRoom(id1, id2) {
    return [id1, id2].sort().join("_");
}

// Stats Tracker
let messageCountWindow = 0;
setInterval(() => { messageCountWindow = 0; }, 60000); // Reset every minute

function sendAdminUpdate() {
    if (!adminSocketId) return;

    const data = {
        users,
        rooms,
        stats: {
            flow: messageCountWindow,
            load: Math.floor((Object.keys(users).length / 100) * 100)
        }
    };

    io.to(adminSocketId).emit("admin-update", data);
}

io.on("connection", (socket) => {
    const isAdmin = socket.handshake.query.admin === "true";

    if (isAdmin) {
        adminSocketId = socket.id;
        console.log("Admin connected");
        sendAdminUpdate();
    } else {
        console.log("User connected:", socket.id);
    }

    function completeLogin(username, mode) {
        users[socket.id] = {
            id: socket.id,
            name: username,
            mode: mode
        };

        socket.emit("joined", users[socket.id]);
        sendAdminUpdate();

        // Initialize contacts immediately to avoid race condition with start-chat-init
        contacts[socket.id] = [];

        // Load metadata (Pinned/Muted) then contacts
        let pinned = [];
        let muted = [];

        db.all("SELECT contact FROM pinned WHERE owner = ?", [username], (err, pRows) => {
            if (pRows) pinned = pRows.map(r => r.contact);

            db.all("SELECT contact FROM muted WHERE owner = ?", [username], (err, mRows) => {
                if (mRows) muted = mRows.map(r => r.contact);

                // Now load contacts
                db.all(
                    "SELECT contact, roomId FROM contacts WHERE owner = ?",
                    [username],
                    (err, rows) => {
                        if (!err && rows) {
                            // IMPORTANT: rebuild memory state
                            contacts[socket.id] = rows.map(r => ({
                                name: r.contact,
                                roomId: r.roomId,
                                pinned: pinned.includes(r.contact),
                                muted: muted.includes(r.contact)
                            }));

                            // auto-join all contact rooms
                            contacts[socket.id].forEach(c => {
                                socket.join(c.roomId);
                            });

                            // NOW tell client
                            socket.emit("contacts-update", contacts[socket.id]);

                            // Announce online status
                            users[socket.id].online = true;
                            // ... (rest of notification logic is same)
                            contacts[socket.id].forEach(c => {
                                const targetSocket = Object.values(users).find(u => u.name === c.name);
                                if (targetSocket) {
                                    io.to(targetSocket.id).emit("status-update", {
                                        user: users[socket.id].name,
                                        online: true
                                    });

                                    // Also tell me if THEY are online
                                    if (targetSocket.online) {
                                        socket.emit("status-update", {
                                            user: c.name,
                                            online: true
                                        });
                                    }
                                }
                            });
                        }
                    }
                );
            });
        });
    }

    socket.on("join", (data) => {
        // ... (login logic remains same)
        if (data.mode === "constant") {
            db.get(
                "SELECT * FROM users WHERE username = ?",
                [data.name],
                (err, row) => {
                    if (!row) {
                        // first-time registration
                        db.run(
                            "INSERT INTO users (username, password) VALUES (?, ?)",
                            [data.name, data.password],
                            () => completeLogin(data.name, "constant")
                        );
                    } else {
                        // existing user → check password
                        if (row.password !== data.password) {
                            socket.emit("login-error", "Wrong password");
                            return;
                        }
                        completeLogin(data.name, "constant");
                    }
                }
            );
        } else {
            completeLogin("Guest_" + Math.floor(Math.random() * 10000), "public");
        }
    });

    // ... (Add Contact Logic - Update to support pin/mute preservation if needed, but for now simple add)

    // Advanced Features Handlers
    socket.on("edit-message", ({ id, text, roomId }) => {
        db.run(
            "UPDATE messages SET text = ?, edited = 1 WHERE id = ?",
            [text, id],
            function (err) {
                if (!err && this.changes > 0) {
                    io.to(roomId).emit("message-edited", { id, text });
                }
            }
        );
    });

    socket.on("delete-message", ({ id, roomId }) => {
        db.run("DELETE FROM messages WHERE id = ?", [id], function (err) {
            if (!err) {
                io.to(roomId).emit("message-deleted", id);
                if (adminSocketId) io.to(adminSocketId).emit("admin-message-deleted", { roomId, id });
            }
        });
    });


    socket.on("pin-chat", ({ contact }) => {
        const me = users[socket.id];
        if (!me) return;
        db.run("INSERT OR REPLACE INTO pinned (owner, contact) VALUES (?, ?)", [me.name, contact]);
        // Update local memory
        const c = contacts[socket.id].find(c => c.name === contact);
        if (c) c.pinned = true;
        socket.emit("contacts-update", contacts[socket.id]);
    });

    socket.on("unpin-chat", ({ contact }) => {
        const me = users[socket.id];
        if (!me) return;
        db.run("DELETE FROM pinned WHERE owner = ? AND contact = ?", [me.name, contact]);
        const c = contacts[socket.id].find(c => c.name === contact);
        if (c) c.pinned = false;
        socket.emit("contacts-update", contacts[socket.id]);
    });

    socket.on("mute-chat", ({ contact }) => {
        const me = users[socket.id];
        if (!me) return;
        db.run("INSERT OR REPLACE INTO muted (owner, contact) VALUES (?, ?)", [me.name, contact]);
        const c = contacts[socket.id].find(c => c.name === contact);
        if (c) c.muted = true;
        socket.emit("contacts-update", contacts[socket.id]);
    });

    socket.on("unmute-chat", ({ contact }) => {
        const me = users[socket.id];
        if (!me) return;
        db.run("DELETE FROM muted WHERE owner = ? AND contact = ?", [me.name, contact]);
        const c = contacts[socket.id].find(c => c.name === contact);
        if (c) c.muted = false;
        socket.emit("contacts-update", contacts[socket.id]);
    });


    socket.on("add-contact", (targetName) => {
        const me = users[socket.id];
        if (!me) return; // Allow guests

        const targetEntry = Object.values(users).find(
            u => u.name === targetName
        );

        if (!targetEntry) {
            socket.emit("contact-error", "User not found online");
            return;
        }

        // Generate consistent room ID (sorted IDs) - Note: Guest IDs change on refresh, effectively ephemeral
        // Use NAMES for room ID stability if registered, but socket ID for guests? 
        // Current getPrivateRoom uses socket.id. Wait.
        // If we use socket.id, registered users also get new room IDs on reconnect?
        // NO. `users[socket.id].id` is socket.id.
        // We should really use usernames for registered users to persistent rooms.
        // BUT for guests, socket ID is the only unique thing.
        // Current implementation: uses `me.id` which IS socket.id. 
        // This means rooms are ephemeral even for registered users unless we changed `users` object structure?
        // Checking `completeLogin`: users[socket.id].id = socket.id. 
        // So yes, rooms are currently ephemeral per session id.
        // To fix persistence properly: We need consistent user IDs.
        // But for this "Guest Chat" fix, we just need to allow it.

        const roomId = getPrivateRoom(me.id, targetEntry.id);

        contacts[me.id] ??= [];
        contacts[targetEntry.id] ??= [];

        if (!contacts[me.id].some(c => c.name === targetEntry.name)) {
            contacts[me.id].push({ id: targetEntry.id, name: targetEntry.name, roomId });
            contacts[targetEntry.id].push({ id: me.id, name: me.name, roomId });

            // Only persist if BOTH are constant
            if (me.mode === "constant" && targetEntry.mode === "constant") {
                db.run(
                    "INSERT OR IGNORE INTO contacts (owner, contact, roomId) VALUES (?, ?, ?)",
                    [me.name, targetEntry.name, roomId]
                );
                db.run(
                    "INSERT OR IGNORE INTO contacts (owner, contact, roomId) VALUES (?, ?, ?)",
                    [targetEntry.name, me.name, roomId]
                );
            }
        }

        // Join both users to the room immediately
        socket.join(roomId);
        io.in(targetEntry.id).socketsJoin(roomId);

        socket.emit("contacts-update", contacts[me.id]);
        io.to(targetEntry.id).emit("contacts-update", contacts[targetEntry.id]);

        // FIX: Immediately exchange status updates
        socket.emit("status-update", {
            user: targetEntry.name,
            online: true
        });
        io.to(targetEntry.id).emit("status-update", {
            user: me.name,
            online: true
        });
    });

    socket.on("refresh-contacts", () => {
        socket.emit("contacts-update", contacts[socket.id] || []);
    });

    function sendAdminUpdate() {
        if (!adminSocketId) return;

        const data = {
            users,
            rooms,
            stats: {
                flow: messageCountWindow,
                load: Math.floor((Object.keys(users).length / 100) * 100) // Simple % based on 100 users max
            }
        };

        io.to(adminSocketId).emit("admin-update", data);
    }

    socket.on("join-room", (data) => {
        // Support both string (legacy) and object {roomId, invisible}
        const roomId = (typeof data === 'object') ? data.roomId : data;
        const invisible = (typeof data === 'object') ? data.invisible : false;

        console.log(`${socket.id} requesting history for room ${roomId} (invisible: ${invisible})`);

        // Admin must join the Socket.IO room to send/receive messages
        socket.join(roomId);

        db.all(
            "SELECT id, sender, text, time, edited FROM messages WHERE roomId = ? ORDER BY time ASC",
            [roomId],
            (err, rows) => {
                if (!err) {
                    socket.emit("room-history", rows);
                }
            }
        );

        if (!rooms[roomId]) {
            rooms[roomId] = { users: [], messages: [], locked: false };
        }

        // Only track user if NOT invisible (e.g. Admin viewing)
        if (!invisible && !rooms[roomId].users.includes(socket.id)) {
            rooms[roomId].users.push(socket.id);
        }

        sendAdminUpdate();
    });

    socket.on("leave-room", (roomId) => {
        socket.leave(roomId);
    });

    socket.on("private-message", ({ roomId, text }) => {
        const user = users[socket.id];
        const isAdmin = socket.id === adminSocketId;

        // Allow either regular user OR admin
        if (!user && !isAdmin) return;

        let room = rooms[roomId];
        if (!room) {
            rooms[roomId] = { users: [], messages: [], locked: false };
            room = rooms[roomId];
        }

        // Admin can bypass locks
        if (room.locked && !isAdmin) return;

        const senderName = isAdmin ? "System Admin" : user.name;

        const msg = {
            id: Date.now(),
            roomId,
            sender: senderName,
            text,
            time: Date.now()
        };

        // Update Stats
        messageCountWindow++;

        // Save to DB
        db.run(
            "INSERT INTO messages (roomId, sender, text, time) VALUES (?, ?, ?, ?)",
            [roomId, msg.sender, msg.text, msg.time],
            function (err) {
                if (!err) {
                    msg.id = this.lastID;
                    io.to(roomId).emit("message", msg);
                    if (adminSocketId) {
                        io.to(adminSocketId).emit("admin-message", { roomId, msg });
                    }
                }
            }
        );

        room.messages.push(msg);
        sendAdminUpdate();
    });

    // Admin Controls
    socket.on("global-lockdown", () => {
        if (socket.id !== adminSocketId) return;
        Object.values(rooms).forEach(r => r.locked = true);
        sendAdminUpdate();
    });

    socket.on("lock-room", (roomId) => {
        if (socket.id !== adminSocketId) return;
        if (rooms[roomId]) rooms[roomId].locked = true;
        sendAdminUpdate();
    });

    socket.on("unlock-room", (roomId) => {
        if (socket.id !== adminSocketId) return;
        if (rooms[roomId]) rooms[roomId].locked = false;
        sendAdminUpdate();
    });

    socket.on("kick-user", (userId) => {
        if (socket.id !== adminSocketId) return;
        io.to(userId).disconnectSockets(true);
    });


    socket.on("typing", ({ roomId, name }) => {
        socket.to(roomId).emit("typing", name);
    });

    socket.on("message-read", ({ roomId }) => {
        socket.to(roomId).emit("message-status", {
            roomId,
            status: "read"
        });
    });

    socket.on("start-chat-init", () => {
        // Initial status check for contacts
        if (contacts[socket.id]) {
            contacts[socket.id].forEach(c => {
                const contactSocket = Object.values(users).find(u => u.name === c.name && u.online);
                if (contactSocket) {
                    socket.emit("status-update", {
                        user: c.name,
                        online: true
                    });
                }
            });
        }
    });

    socket.on("disconnect", () => {
        if (socket.id === adminSocketId) {
            adminSocketId = null;
            console.log("Admin disconnected");
        } else {
            console.log("User disconnected:", socket.id);
            if (users[socket.id]) {
                const name = users[socket.id].name;
                users[socket.id].online = false;
                users[socket.id].lastSeen = Date.now();

                // Notify contacts
                if (contacts[socket.id]) {
                    contacts[socket.id].forEach(c => {
                        // Find contact's socket(s) - naive approach using stored IDs might be stale if they reconnected?
                        // Better: Broadcast to all, client filters? Or find active sockets for contact name.
                        // For prototype: io.to(c.id) if c.id is current.
                        // Actually c.id in contacts might be old.
                        // Let's iterate active users to find who has this user as contact? Too O(N).
                        // Simpler: iterate `contacts[socket.id]` (these are people I added).
                        // Wait, `contacts` is "my contacts".
                        // If I disconnect, I should notify people who have ME as a contact.
                        // 双向 relationships? In `add-contact` we added to both. So `contacts[socket.id]` contains people who have me.

                        // We stored {id, ...} in database contact, but `contacts` in memory is rebuilt on login with `roomId` and `name`. 
                        // Wait, previous `completeLogin` rebuilt contacts with `name` and `roomId`. It did NOT store `id` (socket id).
                        // So `c.id` is missing in `contacts[socket.id]`.

                        // We need to find the socket ID of the contact by name.
                        const targetSocket = Object.values(users).find(u => u.name === c.name);
                        if (targetSocket) {
                            io.to(targetSocket.id).emit("status-update", {
                                user: name,
                                online: false,
                                lastSeen: Date.now()
                            });
                        }
                    });
                }

                delete users[socket.id];
            }

            for (const roomId in rooms) {
                rooms[roomId].users = rooms[roomId].users.filter(id => id !== socket.id);
                if (rooms[roomId].users.length === 0) delete rooms[roomId];
            }
        }
        sendAdminUpdate();
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, "0.0.0.0", () => {
    console.log(`Server running on port ${PORT}`);
});
