// server.js
require('dotenv').config();
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const dns = require('dns');
const mongoose = require('mongoose');
const { Redis } = require('@upstash/redis');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const cookieParser = require('cookie-parser');

const app = express();
app.use(express.json({ limit: '5mb' }));
app.use(cookieParser());
app.use(express.static(path.join(__dirname, 'public')));

const JWT_SECRET = process.env.JWT_SECRET || 'local_chat_app_development_secret_key_987654321';
const FRESH_START = process.env.FRESH_START === 'true';

// ==========================================
// 1. DATABASE & CACHE INTEGRATION (WITH MOCKS)
// ==========================================

let isMongoConnected = false;
let isRedisConnected = false;

const mongoUri = (process.env.MONGODB_URI || '').trim();
const mongoDbName = process.env.MONGODB_DB_NAME || 'chatapp';

function getMongoHost(uri) {
    try {
        return new URL(uri).hostname;
    } catch {
        return 'unknown-host';
    }
}

function configureMongoDns(uri) {
    if (!uri.startsWith('mongodb+srv://')) return;

    const configuredServers = process.env.MONGODB_DNS_SERVERS;
    const dnsServers = configuredServers
        ? configuredServers.split(',').map(server => server.trim()).filter(Boolean)
        : ['1.1.1.1', '8.8.8.8'];

    if (dnsServers.length === 0 || dnsServers.includes('system')) return;

    try {
        dns.setServers(dnsServers);
        if (typeof dns.setDefaultResultOrder === 'function') {
            dns.setDefaultResultOrder('ipv4first');
        }
        console.log(`[SYSTEM] Using DNS servers for MongoDB SRV lookup: ${dnsServers.join(', ')}`);
    } catch (err) {
        console.warn('[SYSTEM] Could not configure MongoDB DNS servers. Continuing with system DNS.', err.message);
    }
}

// In-Memory Database Fallback - Fresh start
const localDbMock = {
    users: [],
    messages: [],
    groups: [],
    async findUser(username) {
        return this.users.find(u => u.username.toLowerCase() === username.toLowerCase());
    },
    async getAllUsers() {
        return this.users.map(u => ({ username: u.username, avatar: u.avatar }));
    },
    async createUser(username, hashedPassword, avatar) {
        const newUser = {
            _id: 'mock_u_' + Math.random().toString(36).substr(2, 9),
            username,
            password: hashedPassword,
            avatar: avatar || '🧸',
            createdAt: new Date()
        };
        this.users.push(newUser);
        return newUser;
    },
    async getRecentMessages(roomId = 'lounge', limit = 50) {
        return this.messages.filter(m => m.roomId === roomId).slice(-limit);
    },
    async saveMessage(sender, content, type = 'chat', roomId = 'lounge') {
        const newMsg = {
            _id: 'mock_m_' + Math.random().toString(36).substr(2, 9),
            sender,
            content,
            type,
            roomId,
            timestamp: new Date()
        };
        this.messages.push(newMsg);
        return newMsg;
    },
    async createGroup(name, creator, members = [], avatar) {
        const newGroup = {
            _id: 'mock_g_' + Math.random().toString(36).substr(2, 9),
            name,
            creator,
            members: Array.from(new Set([creator, ...members])),
            avatar: avatar || '🧸',
            theme: 'pink',
            createdAt: new Date()
        };
        this.groups.push(newGroup);
        return newGroup;
    },
    async getGroupsForUser(username) {
        return this.groups.filter(g => g.members.includes(username));
    },
    async leaveGroup(groupId, username) {
        const group = this.groups.find(g => g._id === groupId);
        if (group) {
            group.members = group.members.filter(m => m !== username);
        }
        return group;
    },
    async updateGroupMembers(groupId, members) {
        const group = this.groups.find(g => g._id === groupId);
        if (group) {
            group.members = Array.from(new Set([group.creator, ...members]));
        }
        return group;
    },
    async updateGroupAvatar(groupId, avatar) {
        const group = this.groups.find(g => g._id === groupId);
        if (group) {
            group.avatar = avatar;
        }
        return group;
    },
    async updateGroupTheme(groupId, theme) {
        const group = this.groups.find(g => g._id === groupId);
        if (group) {
            group.theme = theme;
        }
        return group;
    },
    async deleteGroup(groupId) {
        const groupIndex = this.groups.findIndex(g => g._id === groupId);
        if (groupIndex === -1) return null;
        const [deletedGroup] = this.groups.splice(groupIndex, 1);
        this.messages = this.messages.filter(m => m.roomId !== `group_${groupId}`);
        return deletedGroup;
    },
    async updateUserAvatar(username, avatar) {
        const user = this.users.find(u => u.username === username);
        if (user) {
            user.avatar = avatar;
        }
        return user;
    }
};

// Define Mongoose Schemas if Mongo URI exists
let User, Message, Group;
let mongoConnectionPromise = Promise.resolve();
if (mongoUri) {
    configureMongoDns(mongoUri);
    console.log(`[SYSTEM] Attempting to connect to MongoDB Atlas at ${getMongoHost(mongoUri)}...`);
    mongoConnectionPromise = mongoose.connect(mongoUri, {
        dbName: mongoDbName,
        serverSelectionTimeoutMS: 5000,
        family: 4
    })
        .then(() => {
            isMongoConnected = true;
            console.log(`[DATABASE] Successfully connected to MongoDB Atlas database "${mongoDbName}"!`);
        })
        .catch(err => {
            console.error('[DATABASE] MongoDB connection failed. Registration requires MongoDB when MONGODB_URI is configured.', err.message);
            throw err;
        });

    const userSchema = new mongoose.Schema({
        username: { type: String, required: true, unique: true, lowercase: true, trim: true },
        password: { type: String, required: true },
        avatar: { type: String },
        createdAt: { type: Date, default: Date.now }
    });
    User = mongoose.model('User', userSchema);

    const messageSchema = new mongoose.Schema({
        sender: { type: String, required: true },
        content: { type: String, required: true },
        type: { type: String, default: 'chat' },
        roomId: { type: String, default: 'lounge', index: true },
        timestamp: { type: Date, default: Date.now }
    });
    Message = mongoose.model('Message', messageSchema);

    const groupSchema = new mongoose.Schema({
        name: { type: String, required: true },
        creator: { type: String, required: true },
        members: [{ type: String }],
        avatar: { type: String },
        theme: { type: String, default: 'pink' },
        createdAt: { type: Date, default: Date.now }
    });
    Group = mongoose.model('Group', groupSchema);
} else {
    console.warn('[SYSTEM] MONGODB_URI is not defined. Falling back to IN-MEMORY DATABASE.');
}

// -- B. Upstash Redis Setup --
const redisUrl = process.env.UPSTASH_REDIS_REST_URL;
const redisToken = process.env.UPSTASH_REDIS_REST_TOKEN;
let redis;

// In-memory Redis Fallback
const localRedisMock = {
    onlineUsers: new Set(),
    cachedMessages: {},
    async sadd(key, member) {
        this.onlineUsers.add(member);
        return 1;
    },
    async srem(key, member) {
        return this.onlineUsers.delete(member) ? 1 : 0;
    },
    async smembers(key) {
        return Array.from(this.onlineUsers);
    },
    async lrange(key, start, stop) {
        if (!this.cachedMessages[key]) return [];
        return this.cachedMessages[key].slice(start, stop === -1 ? undefined : stop + 1);
    },
    async rpush(key, value) {
        if (!this.cachedMessages[key]) this.cachedMessages[key] = [];
        const parsed = typeof value === 'string' ? JSON.parse(value) : value;
        this.cachedMessages[key].push(parsed);
        return this.cachedMessages[key].length;
    },
    async ltrim(key, start, stop) {
        if (!this.cachedMessages[key]) return 'OK';
        this.cachedMessages[key] = this.cachedMessages[key].slice(start, stop === -1 ? undefined : stop + 1);
        return 'OK';
    },
    async del(...keys) {
        keys.forEach(key => {
            if (key === 'online_users') {
                this.onlineUsers.clear();
            } else {
                delete this.cachedMessages[key];
            }
        });
        return keys.length;
    }
};

if (redisUrl && redisToken) {
    try {
        redis = new Redis({
            url: redisUrl,
            token: redisToken
        });
        isRedisConnected = true;
        console.log('[CACHE] Successfully connected to Upstash Redis REST Client!');
    } catch (err) {
        console.warn('[CACHE] Upstash Redis Configuration failed! Falling back to IN-MEMORY REDIS MOCK.', err.message);
    }
} else {
    console.warn('[SYSTEM] UPSTASH_REDIS_REST_URL or UPSTASH_REDIS_REST_TOKEN are not defined. Falling back to IN-MEMORY REDIS MOCK.');
}

const getRedisClient = () => isRedisConnected ? redis : localRedisMock;

async function clearFreshStartData() {
    if (!FRESH_START) {
        localRedisMock.onlineUsers.clear();
        localRedisMock.cachedMessages = {};
        return;
    }

    localDbMock.users = [];
    localDbMock.messages = [];
    localDbMock.groups = [];
    localRedisMock.onlineUsers.clear();
    localRedisMock.cachedMessages = {};

    try {
        if (isMongoConnected) {
            await Promise.all([
                User.deleteMany({}),
                Message.deleteMany({}),
                Group.deleteMany({})
            ]);
            console.log('[SYSTEM] Fresh start enabled: cleared MongoDB users, messages, and groups.');
        }
    } catch (err) {
        console.warn('[SYSTEM] Fresh start MongoDB cleanup failed:', err.message);
    }

    try {
        if (isRedisConnected) {
            const historyKeys = await redis.keys('chat_history:*');
            const keysToDelete = ['online_users', ...historyKeys];
            if (keysToDelete.length > 0) {
                await redis.del(...keysToDelete);
            }
            console.log('[SYSTEM] Fresh start enabled: cleared Redis online users.');
        }
    } catch (err) {
        console.warn('[SYSTEM] Fresh start Redis cleanup failed:', err.message);
    }
}

// ==========================================
// 2. AUTHENTICATION MIDDLEWARE & ENDPOINTS
// ==========================================

const authenticateToken = async (req, res, next) => {
    let token = req.cookies.token;
    if (!token && req.headers['authorization']) {
        const authHeader = req.headers['authorization'];
        if (authHeader.startsWith('Bearer ')) {
            token = authHeader.split(' ')[1];
        }
    }
    if (!token) {
        return res.status(401).json({ error: 'Access Denied. No token provided.' });
    }
    try {
        const decoded = jwt.verify(token, JWT_SECRET);
        req.user = decoded;
        next();
    } catch (err) {
        res.status(403).json({ error: 'Invalid or expired authentication token.' });
    }
};

// -- REST ROUTES --

// Signup endpoint
app.post('/api/auth/signup', async (req, res) => {
    try {
        let { username, password, avatar } = req.body;
        if (!username || !password) {
            return res.status(400).json({ error: 'Username and password are required.' });
        }
        username = username.trim();
        if (username.length < 3 || username.length > 15) {
            return res.status(400).json({ error: 'Username must be between 3 and 15 characters.' });
        }

        let userExists = false;
        if (isMongoConnected) {
            const existingUser = await User.findOne({ username: username.toLowerCase() });
            if (existingUser) userExists = true;
        } else {
            const existingUser = await localDbMock.findUser(username);
            if (existingUser) userExists = true;
        }
        if (userExists) {
            return res.status(400).json({ error: 'Username is already taken.' });
        }

        const salt = await bcrypt.genSalt(10);
        const hashedPassword = await bcrypt.hash(password, salt);
        if (!avatar) {
            avatar = '🧸';
        }

        let user;
        if (isMongoConnected) {
            user = new User({
                username: username,
                password: hashedPassword,
                avatar
            });
            await user.save();
        } else {
            user = await localDbMock.createUser(username, hashedPassword, avatar);
        }

        const token = jwt.sign(
            { id: user._id, username: user.username, avatar: user.avatar },
            JWT_SECRET,
            { expiresIn: '7d' }
        );

        res.cookie('token', token, {
            httpOnly: true,
            secure: process.env.NODE_ENV === 'production',
            maxAge: 7 * 24 * 60 * 60 * 1000
        });

        try {
            const userRegisteredPayload = JSON.stringify({
                type: 'user_registered',
                user: {
                    username: user.username,
                    avatar: user.avatar
                }
            });
            wss.clients.forEach(c => {
                if (c.readyState === WebSocket.OPEN) {
                    c.send(userRegisteredPayload);
                }
            });
        } catch (wsErr) {
            console.warn('[WS BROADCAST ERROR] Failed to broadcast new user signup:', wsErr.message);
        }

        res.status(201).json({
            success: true,
            token,
            user: {
                id: user._id,
                username: user.username,
                avatar: user.avatar
            }
        });
    } catch (error) {
        console.error('[SIGNUP ERROR]', error);
        res.status(500).json({ error: 'An internal server error occurred during registration.' });
    }
});

// Login endpoint
app.post('/api/auth/login', async (req, res) => {
    try {
        let { username, password } = req.body;
        if (!username || !password) {
            return res.status(400).json({ error: 'Username and password are required.' });
        }
        username = username.trim();

        let user;
        if (isMongoConnected) {
            user = await User.findOne({ username: username.toLowerCase() });
        } else {
            user = await localDbMock.findUser(username);
        }
        if (!user) {
            return res.status(400).json({ error: 'Invalid username or password.' });
        }

        const isMatch = await bcrypt.compare(password, user.password);
        if (!isMatch) {
            return res.status(400).json({ error: 'Invalid username or password.' });
        }

        const token = jwt.sign(
            { id: user._id, username: user.username, avatar: user.avatar },
            JWT_SECRET,
            { expiresIn: '7d' }
        );

        res.cookie('token', token, {
            httpOnly: true,
            secure: process.env.NODE_ENV === 'production',
            maxAge: 7 * 24 * 60 * 60 * 1000
        });

        res.status(200).json({
            success: true,
            token,
            user: {
                id: user._id,
                username: user.username,
                avatar: user.avatar
            }
        });
    } catch (error) {
        console.error('[LOGIN ERROR]', error);
        res.status(500).json({ error: 'An internal server error occurred during login.' });
    }
});

// Get current user details
app.get('/api/auth/me', authenticateToken, async (req, res) => {
    res.status(200).json({
        success: true,
        user: req.user
    });
});

// Logout endpoint
app.post('/api/auth/logout', (req, res) => {
    res.clearCookie('token');
    res.status(200).json({ success: true, message: 'Logged out successfully.' });
});

// Get list of all registered users
app.get('/api/users', authenticateToken, async (req, res) => {
    try {
        let userList = [];
        if (isMongoConnected) {
            const dbUsers = await User.find({}, 'username avatar');
            userList = dbUsers.map(u => ({ username: u.username, avatar: u.avatar }));
        } else {
            userList = await localDbMock.getAllUsers();
        }
        res.status(200).json({ success: true, users: userList });
    } catch (error) {
        console.error('[GET USERS ERROR]', error);
        res.status(500).json({ error: 'Failed to retrieve users' });
    }
});

// Update user avatar - now returns new token
app.put('/api/users/avatar', authenticateToken, async (req, res) => {
    try {
        const { avatar } = req.body;
        if (!avatar) {
            return res.status(400).json({ error: 'Avatar is required.' });
        }
        const username = req.user.username;

        let updatedUser;
        if (isMongoConnected) {
            const user = await User.findOne({ username: username.toLowerCase() });
            if (!user) {
                return res.status(404).json({ error: 'User not found.' });
            }
            user.avatar = avatar;
            await user.save();
            updatedUser = user;
        } else {
            const user = await localDbMock.updateUserAvatar(username, avatar);
            if (!user) {
                return res.status(404).json({ error: 'User not found.' });
            }
            updatedUser = user;
        }

        // Generate new token with updated avatar
        const newToken = jwt.sign(
            { id: updatedUser._id, username: updatedUser.username, avatar: updatedUser.avatar },
            JWT_SECRET,
            { expiresIn: '7d' }
        );

        res.cookie('token', newToken, {
            httpOnly: true,
            secure: process.env.NODE_ENV === 'production',
            maxAge: 7 * 24 * 60 * 60 * 1000
        });

        res.status(200).json({
            success: true,
            token: newToken,
            user: {
                id: updatedUser._id,
                username: updatedUser.username,
                avatar: updatedUser.avatar
            }
        });
    } catch (error) {
        console.error('[UPDATE AVATAR ERROR]', error);
        res.status(500).json({ error: 'Failed to update avatar.' });
    }
});

// Get groups for the logged-in user
app.get('/api/groups', authenticateToken, async (req, res) => {
    try {
        let groupsList = [];
        if (isMongoConnected) {
            groupsList = await Group.find({ members: req.user.username });
        } else {
            groupsList = await localDbMock.getGroupsForUser(req.user.username);
        }
        groupsList.forEach(cacheGroupMembers);
        res.status(200).json({ success: true, groups: groupsList });
    } catch (error) {
        console.error('[GET GROUPS ERROR]', error);
        res.status(500).json({ error: 'Failed to retrieve groups.' });
    }
});

// Create a new group
app.post('/api/groups', authenticateToken, async (req, res) => {
    try {
        const { name, members } = req.body;
        if (!name || !name.trim()) {
            return res.status(400).json({ error: 'Group name is required.' });
        }
        if (!members || members.length === 0) {
            return res.status(400).json({ error: 'At least one member must be selected to create a group.' });
        }
        const creator = req.user.username;
        let finalMembers = Array.from(new Set([creator, ...(members || [])]));
        const groupAvatar = '🧸';

        let newGroup;
        if (isMongoConnected) {
            newGroup = new Group({
                name: name.trim(),
                creator,
                members: finalMembers,
                avatar: groupAvatar,
                theme: 'pink'
            });
            await newGroup.save();
        } else {
            newGroup = await localDbMock.createGroup(name.trim(), creator, finalMembers, groupAvatar);
        }
        cacheGroupMembers(newGroup);

        const groupCreatedPayload = JSON.stringify({
            type: 'group_created',
            group: newGroup
        });
        finalMembers.forEach(memberUsername => {
            const socketSet = userSockets.get(memberUsername);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) {
                        s.send(groupCreatedPayload);
                    }
                });
            }
        });

        res.status(201).json({ success: true, group: newGroup });
    } catch (error) {
        console.error('[CREATE GROUP ERROR]', error);
        res.status(500).json({ error: 'Failed to create group.' });
    }
});

// Update group photo
app.put('/api/groups/:id/photo', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const { avatar } = req.body;

        let group;
        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (!group) return res.status(404).json({ error: 'Group not found.' });
            group.avatar = avatar;
            await group.save();
        } else {
            const tempGroup = localDbMock.groups.find(g => g._id === groupId);
            if (!tempGroup) return res.status(404).json({ error: 'Group not found.' });
            group = await localDbMock.updateGroupAvatar(groupId, avatar);
        }

        // Broadcast update
        const updatePayload = JSON.stringify({ type: 'group_updated', group });
        group.members.forEach(u => {
            const socketSet = userSockets.get(u);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) {
                        s.send(updatePayload);
                    }
                });
            }
        });

        res.status(200).json({ success: true, group });
    } catch (err) {
        console.error('[UPDATE GROUP PHOTO ERROR]', err);
        res.status(500).json({ error: 'Failed to update group photo.' });
    }
});

// Update group theme
app.put('/api/groups/:id/theme', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const { theme } = req.body;

        let group;
        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (!group) return res.status(404).json({ error: 'Group not found.' });
            group.theme = theme;
            await group.save();
        } else {
            const tempGroup = localDbMock.groups.find(g => g._id === groupId);
            if (!tempGroup) return res.status(404).json({ error: 'Group not found.' });
            group = await localDbMock.updateGroupTheme(groupId, theme);
        }

        // Broadcast update
        const updatePayload = JSON.stringify({ type: 'group_updated', group });
        group.members.forEach(u => {
            const socketSet = userSockets.get(u);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) {
                        s.send(updatePayload);
                    }
                });
            }
        });

        res.status(200).json({ success: true, group });
    } catch (err) {
        console.error('[UPDATE GROUP THEME ERROR]', err);
        res.status(500).json({ error: 'Failed to update group theme.' });
    }
});

// Leave a group
app.post('/api/groups/:id/leave', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const username = req.user.username;
        let group;

        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (group) {
                if (group.creator === username) {
                    return res.status(400).json({ error: 'Group creator cannot leave. You must delete the group instead.' });
                }
                group.members = group.members.filter(m => m !== username);
                await group.save();
            }
        } else {
            const tempGroup = localDbMock.groups.find(g => g._id === groupId);
            if (tempGroup && tempGroup.creator === username) {
                return res.status(400).json({ error: 'Group creator cannot leave. You must delete the group instead.' });
            }
            group = await localDbMock.leaveGroup(groupId, username);
        }

        if (!group) return res.status(404).json({ error: 'Group not found.' });
        cacheGroupMembers(group);

        const broadcastPayload = JSON.stringify({
            type: 'system_message',
            roomId: `group_${group._id}`,
            message: `@${username} left the group.`,
            timestamp: new Date()
        });
        group.members.forEach(u => {
            const socketSet = userSockets.get(u);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) {
                        s.send(broadcastPayload);
                    }
                });
            }
        });

        res.status(200).json({ success: true, group });
    } catch (err) {
        console.error('[LEAVE GROUP ERROR]', err);
        res.status(500).json({ error: 'Failed to leave group.' });
    }
});

// Delete a group. Only the creator can delete the group.
app.delete('/api/groups/:id', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const username = req.user.username;
        let group;

        if (isMongoConnected) {
            if (!mongoose.Types.ObjectId.isValid(groupId)) {
                return res.status(404).json({ error: 'Group not found.' });
            }
            group = await Group.findById(groupId);
            if (!group) return res.status(404).json({ error: 'Group not found.' });
            if (group.creator !== username) {
                return res.status(403).json({ error: 'Only the group creator can delete this group.' });
            }
            await Group.deleteOne({ _id: groupId });
            await Message.deleteMany({ roomId: `group_${groupId}` });
        } else {
            const tempGroup = localDbMock.groups.find(g => g._id === groupId);
            if (!tempGroup) return res.status(404).json({ error: 'Group not found.' });
            if (tempGroup.creator !== username) {
                return res.status(403).json({ error: 'Only the group creator can delete this group.' });
            }
            group = await localDbMock.deleteGroup(groupId);
        }
        removeCachedGroupMembers(groupId);

        try {
            await getRedisClient().del(`chat_history:group_${groupId}`);
        } catch (cacheErr) {
            console.warn('[DELETE GROUP CACHE WARN]', cacheErr.message);
        }

        const groupPayload = JSON.stringify({
            type: 'group_deleted',
            groupId,
            groupName: group.name,
            deletedBy: username
        });

        group.members.forEach(u => {
            const socketSet = userSockets.get(u);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) {
                        s.send(groupPayload);
                    }
                });
            }
        });

        res.status(200).json({ success: true, groupId });
    } catch (err) {
        console.error('[DELETE GROUP ERROR]', err);
        res.status(500).json({ error: 'Failed to delete group.' });
    }
});

// Update group members
app.put('/api/groups/:id/members', authenticateToken, async (req, res) => {
    try {
        const groupId = req.params.id;
        const { members } = req.body;
        let group;
        let affectedMembers = [];

        if (!members || members.length === 0) {
            return res.status(400).json({ error: 'Group must have at least one member.' });
        }

        if (isMongoConnected) {
            group = await Group.findById(groupId);
            if (group) {
                if (group.creator !== req.user.username) {
                    return res.status(403).json({ error: 'Only the group creator can update members.' });
                }
                affectedMembers = [...group.members];
                group.members = Array.from(new Set([group.creator, ...members]));
                await group.save();
            }
        } else {
            const existingGroup = localDbMock.groups.find(g => g._id === groupId);
            if (existingGroup) {
                if (existingGroup.creator !== req.user.username) {
                    return res.status(403).json({ error: 'Only the group creator can update members.' });
                }
                affectedMembers = [...existingGroup.members];
            }
            group = await localDbMock.updateGroupMembers(groupId, members);
        }

        if (!group) return res.status(404).json({ error: 'Group not found.' });
        cacheGroupMembers(group);

        affectedMembers = Array.from(new Set([...affectedMembers, ...group.members]));
        const updatePayload = JSON.stringify({ type: 'group_updated', group });
        affectedMembers.forEach(u => {
            const socketSet = userSockets.get(u);
            if (socketSet) {
                socketSet.forEach(s => {
                    if (s.readyState === WebSocket.OPEN) {
                        s.send(updatePayload);
                    }
                });
            }
        });

        res.status(200).json({ success: true, group });
    } catch (err) {
        console.error('[UPDATE MEMBERS ERROR]', err);
        res.status(500).json({ error: 'Failed to update members.' });
    }
});

// ==========================================
// 3. WEBSOCKET SERVER & REALTIME LOGIC
// ==========================================

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });
const userSockets = new Map();
const groupMembersCache = new Map();

function getRoomGroupId(roomId) {
    return roomId && roomId.startsWith('group_') ? roomId.replace('group_', '') : null;
}

function cacheGroupMembers(group) {
    if (group && group._id && Array.isArray(group.members)) {
        groupMembersCache.set(String(group._id), [...group.members]);
    }
}

function removeCachedGroupMembers(groupId) {
    groupMembersCache.delete(String(groupId));
}

async function broadcastOnlineUsers() {
    try {
        const client = getRedisClient();
        const onlineUsers = await client.smembers('online_users');
        const onlineUserList = onlineUsers.map(username => {
            const socketSet = userSockets.get(username);
            let avatar = '🧸';
            if (socketSet && socketSet.size > 0) {
                const firstSocket = Array.from(socketSet)[0];
                avatar = firstSocket.avatar || '🧸';
            }
            return { username, avatar };
        });
        const payload = JSON.stringify({
            type: 'online_list',
            users: onlineUserList
        });
        wss.clients.forEach(client => {
            if (client.readyState === WebSocket.OPEN) {
                client.send(payload);
            }
        });
    } catch (err) {
        console.error('[PRESENCE BROADCAST ERROR]', err);
    }
}

wss.on('connection', async (ws, req) => {
    const urlParams = new URLSearchParams(req.url.split('?')[1]);
    const token = urlParams.get('token');
    let decodedUser;

    try {
        if (!token) throw new Error('No authentication token provided.');
        decodedUser = jwt.verify(token, JWT_SECRET);
    } catch (err) {
        console.log('[WS] Connection rejected: Unauthenticated client.', err.message);
        ws.send(JSON.stringify({
            type: 'system',
            message: 'Authentication failed. Closing connection.'
        }));
        ws.close(4001, 'Unauthorized');
        return;
    }

    const { username, avatar } = decodedUser;
    ws.username = username;
    ws.avatar = avatar;

    if (!userSockets.has(username)) {
        userSockets.set(username, new Set());
    }
    userSockets.get(username).add(ws);

    console.log(`[WS] User ${username} connected. Total client tabs: ${userSockets.get(username).size}`);

    const client = getRedisClient();
    await client.sadd('online_users', username);

    ws.send(JSON.stringify({
        type: 'system',
        message: `Welcome to the secure chat, @${username}! Connection authenticated.`
    }));

    await broadcastOnlineUsers();

    // Send recent message history
    try {
        const cacheKey = 'chat_history:lounge';
        const cachedRaw = await client.lrange(cacheKey, 0, -1);
        let history = [];
        if (cachedRaw && cachedRaw.length > 0) {
            history = cachedRaw.map(item => typeof item === 'string' ? JSON.parse(item) : item);
        } else {
            if (isMongoConnected) {
                const dbMsgs = await Message.find({ roomId: 'lounge' }).sort({ timestamp: -1 }).limit(50);
                history = dbMsgs.reverse().map(m => ({
                    type: 'chat',
                    roomId: 'lounge',
                    username: m.sender,
                    message: m.content,
                    timestamp: m.timestamp,
                    avatar: m.sender === 'System' ? '🤖' : (m.avatar || '🧸')
                }));
            } else {
                history = await localDbMock.getRecentMessages('lounge', 50);
            }
            for (const msg of history) {
                await client.rpush(cacheKey, JSON.stringify(msg));
            }
            await client.ltrim(cacheKey, -50, -1);
        }

        if (history.length > 0) {
            ws.send(JSON.stringify({
                type: 'history',
                roomId: 'lounge',
                messages: history
            }));
        }
    } catch (err) {
        console.error('[WS] Failed to load chat history:', err.message);
    }

    ws.on('message', async (rawData) => {
        try {
            const parsedData = JSON.parse(rawData.toString());

            const getGroupMembers = async (roomId) => {
                const groupId = getRoomGroupId(roomId);
                if (!groupId) return null;

                const cachedMembers = groupMembersCache.get(String(groupId));
                if (cachedMembers) return cachedMembers;

                if (isMongoConnected) {
                    if (mongoose.Types.ObjectId.isValid(groupId)) {
                        const grp = await Group.findById(groupId);
                        if (grp) {
                            cacheGroupMembers(grp);
                            return grp.members;
                        }
                    }
                    return [];
                }

                const grp = localDbMock.groups.find(g => g._id === groupId);
                if (grp) {
                    cacheGroupMembers(grp);
                    return grp.members;
                }
                return [];
            };

            const checkGroupMembership = async (roomId, uname) => {
                const groupMembers = await getGroupMembers(roomId);
                if (!groupMembers) return true;
                return groupMembers.includes(uname);
            };

            const broadcastToRoom = async (roomId, senderName, broadcastPayload, knownGroupMembers = null) => {
                if (roomId === 'lounge') {
                    wss.clients.forEach(c => {
                        if (c.readyState === WebSocket.OPEN) {
                            c.send(broadcastPayload);
                        }
                    });
                    return;
                }

                if (roomId.startsWith('dm_')) {
                    let otherUser = roomId.substring(3);
                    if (otherUser.startsWith(`${senderName}_`)) {
                        otherUser = otherUser.substring(senderName.length + 1);
                    } else if (otherUser.endsWith(`_${senderName}`)) {
                        otherUser = otherUser.substring(0, otherUser.length - senderName.length - 1);
                    }
                    [senderName, otherUser].forEach(u => {
                        const socketSet = userSockets.get(u);
                        if (socketSet) {
                            socketSet.forEach(s => {
                                if (s.readyState === WebSocket.OPEN) {
                                    s.send(broadcastPayload);
                                }
                            });
                        }
                    });
                    return;
                }

                if (roomId.startsWith('group_')) {
                    const groupMembers = knownGroupMembers || await getGroupMembers(roomId) || [];
                    groupMembers.forEach(u => {
                        const socketSet = userSockets.get(u);
                        if (socketSet) {
                            socketSet.forEach(s => {
                                if (s.readyState === WebSocket.OPEN) {
                                    s.send(broadcastPayload);
                                }
                            });
                        }
                    });
                }
            };

            const persistMessageAndCache = async ({ sender, content, type, roomId, payload }) => {
                if (isMongoConnected) {
                    const newDbMsg = new Message({
                        sender,
                        content,
                        type,
                        roomId
                    });
                    await newDbMsg.save();
                } else {
                    await localDbMock.saveMessage(sender, content, type, roomId);
                }

                const cacheKey = `chat_history:${roomId}`;
                await client.rpush(cacheKey, JSON.stringify(payload));
                await client.ltrim(cacheKey, -50, -1);
            };

            // Handle avatar update
            if (parsedData.type === 'avatar_update') {
                const { username: updateUsername, avatar: newAvatar } = parsedData;
                // Broadcast to all connected clients
                const payload = JSON.stringify({
                    type: 'avatar_update',
                    username: updateUsername,
                    avatar: newAvatar
                });
                wss.clients.forEach(c => {
                    if (c.readyState === WebSocket.OPEN) {
                        c.send(payload);
                    }
                });
                return;
            }

            if (parsedData.type === 'get_history') {
                const targetRoomId = parsedData.roomId || 'lounge';
                if (!(await checkGroupMembership(targetRoomId, username))) {
                    ws.send(JSON.stringify({ type: 'system', message: 'Access denied: You are not a member of this group.' }));
                    return;
                }
                const cacheKey = `chat_history:${targetRoomId}`;
                const cachedRaw = await client.lrange(cacheKey, 0, -1);
                let history = [];
                if (cachedRaw && cachedRaw.length > 0) {
                    history = cachedRaw.map(item => typeof item === 'string' ? JSON.parse(item) : item);
                } else {
                    if (isMongoConnected) {
                        const dbMsgs = await Message.find({ roomId: targetRoomId }).sort({ timestamp: -1 }).limit(50);
                        history = dbMsgs.reverse().map(m => ({
                            type: m.type === 'system_message' ? 'system_message' : 'chat',
                            roomId: targetRoomId,
                            username: m.sender,
                            message: m.content,
                            timestamp: m.timestamp,
                            avatar: m.sender === 'System' ? '🤖' : (m.avatar || '🧸')
                        }));
                    } else {
                        history = await localDbMock.getRecentMessages(targetRoomId, 50);
                    }
                    for (const msg of history) {
                        await client.rpush(cacheKey, JSON.stringify(msg));
                    }
                    await client.ltrim(cacheKey, -50, -1);
                }
                ws.send(JSON.stringify({
                    type: 'history',
                    roomId: targetRoomId,
                    messages: history
                }));
                return;
            }

            // Handle system messages
            if (parsedData.type === 'system_message') {
                const targetRoomId = parsedData.roomId || 'lounge';
                const targetGroupMembers = await getGroupMembers(targetRoomId);
                if (targetGroupMembers && !targetGroupMembers.includes(username)) {
                    ws.send(JSON.stringify({ type: 'system', message: 'Access denied: You are not a member of this group.' }));
                    return;
                }

                const payload = {
                    type: 'system_message',
                    roomId: targetRoomId,
                    message: parsedData.message,
                    timestamp: parsedData.timestamp || new Date()
                };

                const broadcastPayload = JSON.stringify(payload);
                await broadcastToRoom(targetRoomId, username, broadcastPayload, targetGroupMembers);
                persistMessageAndCache({
                    sender: 'System',
                    content: parsedData.message,
                    type: 'system_message',
                    roomId: targetRoomId,
                    payload
                }).catch(err => console.error('[WS] Failed to persist system message:', err.message));
                return;
            }

            const content = parsedData.message;
            if (!content || content.trim() === '') return;

            const targetRoomId = parsedData.roomId || 'lounge';
            const targetGroupMembers = await getGroupMembers(targetRoomId);
            if (targetGroupMembers && !targetGroupMembers.includes(username)) {
                ws.send(JSON.stringify({ type: 'system', message: 'Access denied: You are not a member of this group.' }));
                return;
            }

            const payload = {
                type: 'chat',
                roomId: targetRoomId,
                username: username,
                avatar: avatar || '🧸',
                message: content.trim(),
                timestamp: new Date()
            };

            const broadcastPayload = JSON.stringify(payload);
            await broadcastToRoom(targetRoomId, username, broadcastPayload, targetGroupMembers);
            persistMessageAndCache({
                sender: username,
                content: content.trim(),
                type: 'chat',
                roomId: targetRoomId,
                payload
            }).catch(err => console.error('[WS] Failed to persist chat message:', err.message));
        } catch (error) {
            console.error('[WS] Error processing message:', error.message);
        }
    });

    ws.on('close', async () => {
        const socketSet = userSockets.get(username);
        if (socketSet) {
            socketSet.delete(ws);
            if (socketSet.size === 0) {
                userSockets.delete(username);
                await client.srem('online_users', username);
                console.log(`[WS] User ${username} fully logged off.`);
                await broadcastOnlineUsers();
            } else {
                console.log(`[WS] Closed a tab for ${username}. Remaining tabs: ${socketSet.size}`);
            }
        }
    });
});

// REST push notification route
app.post('/api/notify', authenticateToken, async (req, res) => {
    const { notification } = req.body;
    if (!notification) {
        return res.status(400).json({ error: "Missing 'notification' parameter in request body." });
    }
    console.log(`[HTTP REST] Admin notification broadcast: ${notification}`);
    const notificationPayload = JSON.stringify({
        type: 'notification',
        message: notification,
        timestamp: new Date()
    });
    let activeReceivers = 0;
    wss.clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(notificationPayload);
            activeReceivers++;
        }
    });
    res.status(200).json({
        success: true,
        message: `Notification pushed to ${activeReceivers} active client sessions.`
    });
});

// Start the server - Fresh start with clean data
const PORT = process.env.PORT || 3000;
async function startServer() {
    await mongoConnectionPromise;
    await clearFreshStartData();
    server.listen(PORT, () => {
        console.log(`[SYSTEM] Server listening on http://localhost:${PORT}`);
    });
}

startServer().catch(err => {
    console.error('[SYSTEM] Failed to start server:', err);
    process.exit(1);
});
