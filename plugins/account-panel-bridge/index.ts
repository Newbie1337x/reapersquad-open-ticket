import { api, opendiscord } from "#opendiscord";
import * as discord from "discord.js";
import * as http from "node:http";
import * as https from "node:https";
import * as fs from "node:fs";
import * as path from "node:path";

if (opendiscord.project !== "openticket") {
    throw new api.ODPluginError("This plugin only works in Open Ticket.");
}

// Fail fast on missing key rather than starting with a well-known
// "test-key-123" fallback — that would silently accept anyone with
// knowledge of this repo when APP_API_KEY isn't wired up in prod.
const API_KEY = process.env.APP_API_KEY;
if (!API_KEY || API_KEY.trim().length === 0) {
    throw new api.ODPluginError(
        "APP_API_KEY must be set — the bridge refuses to run with an empty or default key");
}

const BRIDGE_PORT = parseInt(process.env.BRIDGE_PORT || "3005", 10);
const ORCHESTRATOR_URL = process.env.ORCHESTRATOR_URL || "http://localhost:8080";
const AUDIT_OUTBOX_DIR = path.resolve(process.cwd(), ".audit-outbox");
const AUDIT_OUTBOX_RETRY_MS = 30_000;

try { fs.mkdirSync(AUDIT_OUTBOX_DIR, { recursive: true }); } catch { /* ignore */ }

// Shared keep-alive agents. Without these every outbound webhook (one
// per Discord message under load) opens a fresh socket and blows through
// the ephemeral-port range on the host.
const httpAgent = new http.Agent({ keepAlive: true, maxSockets: 32 });
const httpsAgent = new https.Agent({ keepAlive: true, maxSockets: 32 });

// ---------------------------------------------------------------------
// HTTP helper — returns a Promise that resolves on 2xx, rejects otherwise.
// ---------------------------------------------------------------------
function postJson(targetUrl: string, payload: unknown): Promise<void> {
    const url = new URL(targetUrl);
    const body = JSON.stringify(payload);
    const isHttps = url.protocol === "https:";
    const transport = isHttps ? https : http;
    const agent = isHttps ? httpsAgent : httpAgent;
    return new Promise((resolve, reject) => {
        const req = transport.request({
            hostname: url.hostname,
            // Honour the URL's protocol default when no port is present —
            // the previous `|| 80` silently connected HTTPS URLs to :80.
            port: url.port ? Number(url.port) : (isHttps ? 443 : 80),
            path: url.pathname + url.search,
            method: "POST",
            agent,
            headers: {
                "Content-Type": "application/json",
                "Content-Length": Buffer.byteLength(body),
                "X-API-Key": API_KEY
            }
        }, (res) => {
            // Drain the body — otherwise the socket lingers and node warns.
            res.resume();
            if (res.statusCode !== undefined && res.statusCode >= 200 && res.statusCode < 300) {
                resolve();
            } else {
                reject(new Error(`HTTP ${res.statusCode}`));
            }
        });
        req.on("error", reject);
        req.setTimeout(5_000, () => req.destroy(new Error("timeout")));
        req.write(body);
        req.end();
    });
}

async function sleep(ms: number) { return new Promise(r => setTimeout(r, ms)); }

// ---------------------------------------------------------------------
// Outbox — every audit that survives the in-flight retries lands in a
// file on disk. A cron scans .audit-outbox/ every 30s and replays them.
// The orchestrator's audit endpoint is idempotent, so replaying the same
// payload twice is a no-op.
// ---------------------------------------------------------------------
function outboxWrite(payload: any) {
    try {
        const ts = new Date().toISOString().replace(/[:.]/g, "-");
        const file = path.join(AUDIT_OUTBOX_DIR, `${ts}-${payload.eventType}-${payload.ticketId}.json`);
        fs.writeFileSync(file, JSON.stringify(payload, null, 2), "utf8");
        console.error(`[Audit Outbox] Queued for retry: ${file}`);
    } catch (e: any) {
        console.error("[Audit Outbox] Failed to write outbox file:", e?.message ?? e);
    }
}

async function outboxDrain() {
    let entries: string[];
    try {
        entries = fs.readdirSync(AUDIT_OUTBOX_DIR).filter(f => f.endsWith(".json"));
    } catch { return; }
    for (const file of entries) {
        const full = path.join(AUDIT_OUTBOX_DIR, file);
        try {
            const payload = JSON.parse(fs.readFileSync(full, "utf8"));
            await postJson(`${ORCHESTRATOR_URL}/api/v1/tickets/webhook/audit`, payload);
            fs.unlinkSync(full);
            console.log(`[Audit Outbox] Replayed and cleared ${file}`);
        } catch (e: any) {
            console.warn(`[Audit Outbox] Retry still failing for ${file}: ${e?.message ?? e}`);
            // Leave file on disk; next tick will try again.
        }
    }
}

const outboxInterval = setInterval(() => { outboxDrain().catch(() => {}); }, AUDIT_OUTBOX_RETRY_MS);
outboxInterval.unref();

// =====================================================================
// HELPER: Read ticket state using Open Ticket native key-value API
// =====================================================================
function readTicketState(ticket: any) {
    const id = ticket.id?.value ?? ticket.id?.toString() ?? String(ticket.id);

    const isClosed = ticket.get("opendiscord:closed")?.value === true;
    const isClaimed = ticket.get("opendiscord:claimed")?.value === true;
    const isOpen = ticket.get("opendiscord:open")?.value === true;

    const creatorId = ticket.get("opendiscord:opened-by")?.value ?? null;
    const claimedById = ticket.get("opendiscord:claimed-by")?.value ?? null;
    const closedById = ticket.get("opendiscord:closed-by")?.value ?? null;
    const priority = ticket.get("opendiscord:priority")?.value ?? 0;

    // Read form answers (ODQuestionAnswer[])
    const rawAnswers = ticket.get("opendiscord:answers")?.value;
    let formAnswers = "";
    if (Array.isArray(rawAnswers) && rawAnswers.length > 0) {
        formAnswers = rawAnswers
            .filter((a: any) => a.value !== undefined && a.value !== null && a.value !== "")
            .map((a: any) => `📌 **${a.name || a.id || "Pregunta"}:** ${a.value}`)
            .join("\n");
    }

    let status = "OPEN";
    if (isClosed) status = "CLOSED";
    else if (isClaimed) status = "CLAIMED";

    return { id, status, creatorId, claimedById, closedById, priority, formAnswers, isOpen, isClosed, isClaimed };
}

// =====================================================================
// HELPER: Build typed MessageContent parts from a discord.js Message.
// Wire contract consumed by the orchestrator's OpenTicketMapper:
//   { kind: "TEXT",    text }
//   { kind: "MEDIA",   url, kind: IMAGE|GIF|VIDEO|AUDIO|FILE, mimeType, filename?, size? }
//   { kind: "STICKER", url, format: STATIC_PNG|ANIMATED_APNG|LOTTIE|GIF, name }
//   { kind: "EMBED",   title?, description?, imageUrl?, footer? }
// Legacy `attachmentUrls` / `content` are no longer emitted. Kept in sync
// with the backend's MessageContent sealed hierarchy.
// =====================================================================
function deriveMediaKind(mime: string | null | undefined, url: string): "IMAGE" | "GIF" | "VIDEO" | "AUDIO" | "FILE" {
    const m = (mime || "").toLowerCase();
    if (m === "image/gif") return "GIF";
    if (m.startsWith("image/")) return "IMAGE";
    if (m.startsWith("video/")) return "VIDEO";
    if (m.startsWith("audio/")) return "AUDIO";
    const ext = (url.split("?")[0].split(".").pop() || "").toLowerCase();
    if (ext === "gif") return "GIF";
    if (["png", "jpg", "jpeg", "webp", "bmp", "heic", "heif"].includes(ext)) return "IMAGE";
    if (["mp4", "mov", "webm", "mkv", "avi"].includes(ext)) return "VIDEO";
    if (["mp3", "ogg", "oga", "m4a", "wav", "flac", "opus"].includes(ext)) return "AUDIO";
    return "FILE";
}

function stickerFormatName(fmt: number): "STATIC_PNG" | "ANIMATED_APNG" | "LOTTIE" | "GIF" {
    switch (fmt) {
        case 2: return "ANIMATED_APNG";
        case 3: return "LOTTIE";
        case 4: return "GIF";
        default: return "STATIC_PNG";
    }
}

function buildParts(message: any): any[] {
    const parts: any[] = [];

    const text = (typeof extractDiscordMessageContent === "function")
        ? extractDiscordMessageContent(message)
        : (message.content || "");
    if (text) parts.push({ kind: "TEXT", text });

    if (message.attachments && message.attachments.size > 0) {
        message.attachments.forEach((att: any) => {
            if (!att.url) return;
            const mime = att.contentType || null;
            parts.push({
                kind: "MEDIA",
                mediaKind: deriveMediaKind(mime, att.url),
                url: att.url,
                mimeType: mime || undefined,
                filename: att.name || undefined,
                size: att.size ?? undefined,
                width: att.width ?? undefined,
                height: att.height ?? undefined
            });
        });
    }

    if (message.stickers && message.stickers.size > 0) {
        message.stickers.forEach((st: any) => {
            const fmt = st.formatType || st.format || 1;
            let ext = "png";
            if (fmt === 3) ext = "json";
            else if (fmt === 4) ext = "gif";
            parts.push({
                kind: "STICKER",
                url: `https://cdn.discordapp.com/stickers/${st.id}.${ext}`,
                format: stickerFormatName(fmt),
                name: st.name || undefined
            });
        });
    }

    if (message.embeds && message.embeds.length > 0) {
        message.embeds.forEach((embed: any) => {
            const imageUrl = embed.image?.url || embed.thumbnail?.url || undefined;
            const hasContent = embed.title || embed.description || imageUrl || (embed.fields && embed.fields.length);
            if (!hasContent) return;
            parts.push({
                kind: "EMBED",
                title: embed.title || undefined,
                description: embed.description || undefined,
                imageUrl,
                footer: embed.footer?.text || undefined
            });
        });
    }

    return parts;
}

// =====================================================================
// HELPER: Resolve a Discord username from a user ID
// =====================================================================
async function resolveUsername(userId: string | null): Promise<string> {
    if (!userId) return "Desconocido";
    try {
        const client = opendiscord.client.client;
        if (!client) return userId;
        const user = await client.users.fetch(userId).catch(() => null);
        return user?.username ?? userId;
    } catch {
        return userId;
    }
}

// =====================================================================
// HELPER: Extract text content, embed titles/descriptions & attachments
// =====================================================================
function extractDiscordMessageContent(message: any): string {
    if (!message) return "";
    let textContent = (message.content || "").trim();
    
    if (!textContent && message.embeds && message.embeds.length > 0) {
        const embedTexts: string[] = [];
        for (const emb of message.embeds) {
            if (emb.title) embedTexts.push(`**${emb.title}**`);
            if (emb.description) embedTexts.push(emb.description);
            if (emb.fields) {
                for (const f of emb.fields) {
                    embedTexts.push(`**${f.name}:** ${f.value}`);
                }
            }
        }
        textContent = embedTexts.join("\n");
    }

    return textContent;
}

// =====================================================================
// HELPER: Send Audit Webhook to Spring Boot Orchestrator (PostgreSQL)
// =====================================================================
async function sendAuditWebhookToOrchestrator(ticket: any, channel: any, eventType: string, reason?: string, closedBy?: string) {
    let auditPayload: any;
    try {
        const state = readTicketState(ticket);
        const creatorUsername = await resolveUsername(state.creatorId);
        const guildId = channel?.guild?.id || (process.env.TENANT_ID || "");

        let messagesPayload: any[] = [];
        if (channel && channel.messages) {
            const fetchedMessages = await channel.messages.fetch({ limit: 100 }).catch(() => []);
            const messagesArr = Array.from(fetchedMessages.values()).reverse();
            messagesPayload = messagesArr
                .map((m: any) => {
                    const text = extractDiscordMessageContent(m);
                    if (!text) return null;
                    return {
                        id: m.id,
                        senderId: m.author.id,
                        senderUsername: m.author.username,
                        senderType: m.author.bot ? "STAFF" : "CLIENT",
                        content: text,
                        createdAt: m.createdAt ? m.createdAt.toISOString() : new Date().toISOString()
                    };
                })
                .filter(Boolean);
        }

        auditPayload = {
            eventType: eventType,
            tenantId: guildId,
            ticketId: state.id,
            creatorId: state.creatorId || "UNKNOWN",
            creatorUsername: creatorUsername,
            title: channel ? channel.name : `ticket-${state.id}`,
            priority: state.priority === 1 ? "LOW" : state.priority === 3 ? "HIGH" : state.priority === 4 ? "URGENT" : "MEDIUM",
            formAnswers: state.formAnswers,
            reason: reason || "Ticket finalizado en Discord",
            actorUsername: closedBy || "Staff",
            messages: messagesPayload
        };
    } catch (e: any) {
        console.error("[Audit Webhook] Failed to build payload:", e?.message ?? e);
        return;
    }

    // Try inline with exponential backoff: 1s, 3s, 9s. If all attempts
    // fail, drop the payload in the outbox so the periodic drainer picks
    // it up next tick.
    const backoffs = [0, 1_000, 3_000, 9_000];
    for (let i = 0; i < backoffs.length; i++) {
        if (backoffs[i] > 0) await sleep(backoffs[i]);
        try {
            await postJson(`${ORCHESTRATOR_URL}/api/v1/tickets/webhook/audit`, auditPayload);
            if (i > 0) console.log(`[Audit Webhook] Delivered ticket ${auditPayload.ticketId} on attempt ${i + 1}`);
            return;
        } catch (e: any) {
            console.error(`[Audit Webhook] Attempt ${i + 1} failed for ticket ${auditPayload.ticketId}: ${e?.message ?? e}`);
        }
    }
    // Give up inline; hand off to the outbox for later replay.
    outboxWrite(auditPayload);
}

// =====================================================================
// HELPER: Parse JSON body from HTTP request
// =====================================================================
function parseBody(req: http.IncomingMessage): Promise<any> {
    return new Promise((resolve, reject) => {
        let body = "";
        req.on("data", (chunk: Buffer) => { body += chunk.toString(); });
        req.on("end", () => {
            try { resolve(JSON.parse(body)); }
            catch { resolve({}); }
        });
        req.on("error", reject);
    });
}

// =====================================================================
// HTTP API SERVER
// =====================================================================
const server = http.createServer(async (req, res) => {
    // CORS headers for local dev
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, X-API-Key");
    if (req.method === "OPTIONS") {
        res.writeHead(204);
        res.end();
        return;
    }

    // Auth check
    const reqApiKey = req.headers["x-api-key"];
    if (reqApiKey !== API_KEY) {
        res.writeHead(401, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ success: false, error: "Unauthorized" }));
        return;
    }

    const url = (req.url ?? "").split("?")[0];
    const discordClient = opendiscord.client.client;

    /**
     * Get a usable Discord channel object for a ticket channel id.
     *
     * Tries three sources in order of reliability:
     *  1. discord.js channel cache — free, already populated for any channel
     *     the gateway has seen this session.
     *  2. Open Ticket's registry — authoritative but EMPTY right after a bot
     *     restart ("tickets: loaded 0 tickets!"), and it takes a while to
     *     repopulate.
     *  3. REST fetch — the only source that works for history the gateway
     *     never saw (messages sent while the bot was down). client.rest can
     *     come back without a token in this plugin context, so set it
     *     explicitly from the env before falling back to it.
     *
     * Returning null here means the channel is genuinely unreachable.
     */
    const resolveChannel = async (channelId: string): Promise<any> => {
        const cached = discordClient.channels.cache.get(channelId);
        if (cached) return cached;

        const ticket = opendiscord.tickets.get(channelId);
        if (ticket) {
            const ch = await opendiscord.tickets.getTicketChannel(ticket).catch(() => null);
            if (ch) return ch;
        }

        try {
            const token = process.env.TOKEN ?? process.env.DISCORD_BOT_TOKEN;
            if (token && discordClient.rest && !(discordClient.rest as any).options?.authPrefix2) {
                try { discordClient.rest.setToken(token); } catch { /* already set */ }
            }
            return await discordClient.channels.fetch(channelId);
        } catch (err: any) {
            console.error(`[Bridge] channel ${channelId} unreachable:`, err?.message ?? err);
            return null;
        }
    };

    try {
        // =============================================================
        // GET /api/discord/tickets — List all tickets with CORRECT state
        // =============================================================
        if (req.method === "GET" && url === "/api/discord/tickets") {
            const tickets: any[] = [];
            const allTickets = opendiscord.tickets.getAll();

            for (const ticket of allTickets) {
                const state = readTicketState(ticket);
                const creatorUsername = await resolveUsername(state.creatorId);
                const claimedByUsername = state.claimedById ? await resolveUsername(state.claimedById) : null;

                // Get channel name for title
                let title = "ticket-" + creatorUsername;
                try {
                    const channel = await opendiscord.tickets.getTicketChannel(ticket);
                    if (channel) title = channel.name;
                } catch {}

                tickets.push({
                    id: state.id,
                    channelId: state.id,
                    source: "DISCORD",
                    creatorId: state.creatorId,
                    creatorUsername,
                    title,
                    status: state.status,
                    assignedStaffUsername: claimedByUsername,
                    priority: state.priority,
                    formAnswers: state.formAnswers,
                    closeReason: null,
                    closedBy: state.closedById ? await resolveUsername(state.closedById) : null
                });
            }

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true, data: tickets }));
            return;
        }

        // =============================================================
        // GET /api/discord/tickets/:channelId/messages?limit=X&before=Y — Live messages
        // =============================================================
        if (req.method === "GET" && url.startsWith("/api/discord/tickets/") && url.includes("/messages")) {
            const channelId = url.split("/")[4];
            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: true, messages: [] }));
                return;
            }

            // Resolve the channel straight from Discord's REST API first.
            // The Open Ticket in-memory registry is EMPTY after a bot restart
            // ("tickets: loaded 0 tickets!"), and going through it made this
            // endpoint answer 200 + [] for every ticket — which the
            // orchestrator's catch-up sync read as "nothing new", silently
            // dropping every message that arrived while the bot was down.
            // channelId IS the Discord channel id, so REST always works,
            // online-history included. Open Ticket stays as fallback only.
            const channel: any = await resolveChannel(channelId);

            if (!channel || !channel.messages) {
                // Genuinely unreachable channel (deleted, missing perms).
                // Answer 404 rather than an empty 200 so the caller can tell
                // "no messages" apart from "could not read".
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Channel not reachable", messages: [] }));
                return;
            }

            // Parse URL parameters
            const queryParams = new URLSearchParams(req.url?.split("?")[1] || "");
            const beforeParam = queryParams.get("before") || undefined;
            const afterParam = queryParams.get("after") || undefined;
            const limitParam = parseInt(queryParams.get("limit") || "50", 10);
            
            // SECURITY CLAMP: Max 50 to prevent rate-limit saturation
            const fetchLimit = isNaN(limitParam) ? 50 : Math.max(1, Math.min(limitParam, 50));

            const fetchOptions: any = { limit: fetchLimit };
            if (beforeParam) {
                fetchOptions.before = beforeParam;
            }
            if (afterParam) {
                fetchOptions.after = afterParam;
            }

            const fetchedMsgs: any = await channel.messages.fetch(fetchOptions).catch(() => new discord.Collection());
            const messages: any[] = [];

            const sorted = Array.from(fetchedMsgs.values()) as any[];
            for (const m of sorted) {
                // Skip our own echoes. When staff replies from the panel we
                // POST the text to Discord, the bot posts it as
                // "**[Staff X]:** …", and this endpoint would hand it straight
                // back to the orchestrator — which stored it as a SECOND
                // message, so every panel reply showed up twice (once plain,
                // once prefixed). The live-message webhook already filters
                // bot authors; this endpoint has to match that rule or the
                // catch-up path reintroduces the duplicates.
                // Only OUR bot is filtered, so genuine messages from other
                // bots/integrations still come through.
                if (m.author?.id === discordClient.user?.id) continue;

                const parts = buildParts(m);
                if (parts.length === 0) continue;

                messages.push({
                    id: m.id,
                    ticketId: channelId,
                    senderId: m.author.id,
                    senderUsername: m.author.username,
                    senderType: m.author.bot ? "STAFF" : "CLIENT",
                    parts,
                    createdAt: m.createdAt.toISOString()
                });
            }

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true, messages }));
            return;
        }

        // =============================================================
        // GET /api/discord/tickets/:channelId — Single ticket detail
        // =============================================================
        if (req.method === "GET" && url.startsWith("/api/discord/tickets/") && !url.endsWith("/messages")) {
            const channelId = url.split("/")[4];
            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid ticket ID" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            if (!ticket) {
                // Open Ticket's registry is empty after a bot restart, but the
                // Discord channel still exists and the orchestrator already
                // knows this ticket. Answering 404 made the panel treat a live
                // ticket as gone. Degrade to channel-level facts instead.
                const ch: any = await resolveChannel(channelId);

                if (!ch) {
                    res.writeHead(404, { "Content-Type": "application/json" });
                    res.end(JSON.stringify({ success: false, error: "Ticket not found" }));
                    return;
                }

                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({
                    success: true,
                    ticket: {
                        id: channelId,
                        channelId,
                        source: "DISCORD",
                        title: ch.name ?? ("ticket-" + channelId),
                        status: "OPEN",
                        // Unknown without the Open Ticket registry — the
                        // orchestrator keeps whatever it already had for these.
                        creatorId: null,
                        creatorUsername: null,
                        assignedStaffUsername: null,
                        priority: -1,
                        formAnswers: null,
                        closeReason: null,
                        closedBy: null,
                        degraded: true
                    }
                }));
                return;
            }

            const state = readTicketState(ticket);
            const creatorUsername = await resolveUsername(state.creatorId);
            const claimedByUsername = state.claimedById ? await resolveUsername(state.claimedById) : null;
            const closedByUsername = state.closedById ? await resolveUsername(state.closedById) : null;

            let title = "ticket-" + creatorUsername;
            try {
                const channel = await opendiscord.tickets.getTicketChannel(ticket);
                if (channel) title = channel.name;
            } catch {}

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({
                success: true,
                ticket: {
                    id: state.id,
                    channelId: state.id,
                    source: "DISCORD",
                    creatorId: state.creatorId,
                    creatorUsername,
                    title,
                    status: state.status,
                    assignedStaffUsername: claimedByUsername,
                    priority: state.priority,
                    formAnswers: state.formAnswers,
                    closedBy: closedByUsername,
                    closeReason: null
                }
            }));
            return;
        }

        // =============================================================
        // POST /api/discord/typing — Send typing indicator to Discord channel
        // =============================================================
        if (req.method === "POST" && url === "/api/discord/typing") {
            const data = await parseBody(req);
            const { channelId } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            let ch: any = null;
            try {
                ch = await discordClient.channels.fetch(channelId);
            } catch (err: any) {
                console.error("[Bridge Typing] Failed to fetch channel:", err?.message ?? err);
            }

            if (!ch) {
                const ticket = opendiscord.tickets.get(channelId);
                if (ticket) {
                    ch = await opendiscord.tickets.getTicketChannel(ticket).catch(() => null);
                }
            }

            if (ch && typeof ch.sendTyping === "function") {
                await ch.sendTyping().then(() => {
                    console.log(`[Bridge Typing] ✅ Successfully sent typing indicator to channel ${channelId}`);
                }).catch((err: any) => {
                    console.error(`[Bridge Typing] ❌ sendTyping failed for channel ${channelId}:`, err?.message ?? err);
                });
            } else {
                console.warn(`[Bridge Typing] ⚠️ Channel ${channelId} not found or sendTyping is not a function`);
            }

            res.writeHead(202, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // =============================================================
        // POST /api/discord/reply — Send a message to a ticket channel
        // =============================================================
        if (req.method === "POST" && url === "/api/discord/reply") {
            const data = await parseBody(req);
            const { channelId, message, senderName, attachment } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            if (!ticket) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Ticket not found in Open Ticket" }));
                return;
            }

            const channel = await opendiscord.tickets.getTicketChannel(ticket);
            if (!channel) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Channel not found" }));
                return;
            }

            const filesArr: any[] = [];
            if (attachment && attachment.data) {
                try {
                    const rawBase64 = attachment.data.includes(",") ? attachment.data.split(",")[1] : attachment.data;
                    const fileBuffer = Buffer.from(rawBase64, "base64");
                    const attachmentFile = new discord.AttachmentBuilder(fileBuffer, { name: attachment.filename || "adjunto.png" });
                    filesArr.push(attachmentFile);
                } catch (e: any) {
                    console.error("[Bridge Reply Attachment Error]", e.message);
                }
            }

            const sendOptions: any = {
                content: message ? `💬 **[Staff ${senderName || "Soporte"}]:** ${message}` : `💬 **[Staff ${senderName || "Soporte"}]**`
            };
            if (filesArr.length > 0) {
                sendOptions.files = filesArr;
            }

            const sentMsg = await channel.send(sendOptions);
            res.writeHead(200, { "Content-Type": "application/json" });
            // Echo Discord's snowflake back so the orchestrator can promote
            // the message from SENT (single tick) to DELIVERED (double tick).
            res.end(JSON.stringify({ success: true, messageId: sentMsg.id }));
            return;
        }

        // =============================================================
        // POST /api/discord/close — Close a ticket (read-only mode)
        // =============================================================
        if (req.method === "POST" && url === "/api/discord/close") {
            const data = await parseBody(req);
            const { channelId, reason, closedBy } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            if (!ticket) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Ticket not found" }));
                return;
            }

            const channel = await opendiscord.tickets.getTicketChannel(ticket);
            if (!channel) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Channel not found" }));
                return;
            }

            // Set permissions to read-only
            const guild = (channel as any).guild as discord.Guild;
            if (guild) {
                await (channel as any).permissionOverwrites.edit(guild.roles.everyone, {
                    SendMessages: false
                }).catch(() => {});
            }

            // Rename channel to indicate closed
            const chName: string = (channel as any).name || "";
            if (chName && !chName.startsWith("closed-")) {
                await (channel as any).setName(`closed-${chName}`).catch(() => {});
            }

            // Update Open Ticket internal state
            const closedData = ticket.get("opendiscord:closed");
            if (closedData) closedData.value = true;
            const openData = ticket.get("opendiscord:open");
            if (openData) openData.value = false;

            // Send Audit Webhook to Spring Boot Orchestrator (PostgreSQL)
            sendAuditWebhookToOrchestrator(ticket, channel, "CLOSED", reason, closedBy).catch(() => {});

            // Send close embed
            await channel.send({
                embeds: [{
                    title: "🔒 Ticket Cerrado",
                    description: `Cerrado por **${closedBy || "Staff"}**.\n**Razón:** ${reason || "Resuelto."}\n\n*Canal en solo lectura.*`,
                    color: 0xef4444,
                    timestamp: new Date().toISOString()
                }]
            }).catch(() => {});

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // =============================================================
        // POST /api/discord/claim — Claim a ticket
        // =============================================================
        if (req.method === "POST" && url === "/api/discord/claim") {
            const data = await parseBody(req);
            const { channelId, staffName, reason } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            if (!ticket) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Ticket not found" }));
                return;
            }

            const channel = await opendiscord.tickets.getTicketChannel(ticket);
            if (!channel) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Channel not found" }));
                return;
            }

            // Update Open Ticket internal state
            const claimedData = ticket.get("opendiscord:claimed");
            if (claimedData) claimedData.value = true;

            await channel.send({
                embeds: [{
                    title: "👋 Ticket Reclamado",
                    description: `Reclamado por **${staffName || "Staff"}**.${reason ? `\n**Razón:** ${reason}` : ""}`,
                    color: 0x22c55e,
                    timestamp: new Date().toISOString()
                }]
            }).catch(() => {});

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // =============================================================
        // DELETE /api/discord/delete — Delete ticket (remove channel)
        // =============================================================
        if ((req.method === "DELETE" || req.method === "POST") && url === "/api/discord/delete") {
            const data = await parseBody(req);
            const { channelId, reason, deletedBy } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            const channel = ticket
                ? await opendiscord.tickets.getTicketChannel(ticket)
                : null;

            if (channel && ticket) {
                // Send Audit Webhook to Spring Boot Orchestrator (PostgreSQL) before channel is deleted!
                await sendAuditWebhookToOrchestrator(ticket, channel, "DELETED", reason, deletedBy).catch(() => {});

                await channel.send(`🗑️ **[${deletedBy || "Staff"}]:** Eliminando ticket en 3s...`).catch(() => {});
                setTimeout(() => {
                    (channel as any).delete(`Panel Web: ${reason || "Sin razón"}`).catch(() => {});
                }, 3000);
            }

            // Remove from Open Ticket manager
            if (ticket) {
                opendiscord.tickets.remove(ticket.id.value);
            }

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // =============================================================
        // POST /api/discord/reopen — Reopen a closed ticket
        // =============================================================
        if (req.method === "POST" && url === "/api/discord/reopen") {
            const data = await parseBody(req);
            const { channelId, reason, reopenedBy } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            if (!ticket) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Ticket not found" }));
                return;
            }

            const channel = await opendiscord.tickets.getTicketChannel(ticket);
            if (!channel) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Channel not found" }));
                return;
            }

            // Restore channel permissions
            const guild = (channel as any).guild as discord.Guild;
            if (guild) {
                await (channel as any).permissionOverwrites.edit(guild.roles.everyone, {
                    SendMessages: null
                }).catch(() => {});
            }

            // Remove "closed-" prefix if present
            const chName: string = (channel as any).name || "";
            if (chName.startsWith("closed-")) {
                await (channel as any).setName(chName.replace("closed-", "")).catch(() => {});
            }

            // Update Open Ticket internal state
            const closedData = ticket.get("opendiscord:closed");
            if (closedData) closedData.value = false;
            const openData = ticket.get("opendiscord:open");
            if (openData) openData.value = true;
            const reopenedData = ticket.get("opendiscord:reopened");
            if (reopenedData) reopenedData.value = true;

            await channel.send({
                embeds: [{
                    title: "🔓 Ticket Reabierto",
                    description: `Reabierto por **${reopenedBy || "Staff"}**.\n**Razón:** ${reason || "Reabierto desde el panel web."}`,
                    color: 0x3b82f6,
                    timestamp: new Date().toISOString()
                }]
            }).catch(() => {});

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // =============================================================
        // POST /api/discord/unclaim — Unclaim / release a claimed ticket
        // =============================================================
        if (req.method === "POST" && url === "/api/discord/unclaim") {
            const data = await parseBody(req);
            const { channelId, staffName, reason } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            if (!ticket) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Ticket not found" }));
                return;
            }

            const channel = await opendiscord.tickets.getTicketChannel(ticket);
            if (!channel) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Channel not found" }));
                return;
            }

            // Update Open Ticket internal state
            const claimedData = ticket.get("opendiscord:claimed");
            if (claimedData) claimedData.value = false;
            const claimedByData = ticket.get("opendiscord:claimed-by");
            if (claimedByData) claimedByData.value = null;

            await channel.send({
                embeds: [{
                    title: "🔄 Ticket Liberado",
                    description: `Este ticket ha sido liberado por **${staffName || "Staff"}** y está disponible nuevamente para el equipo de soporte.${reason ? `\n**Razón:** ${reason}` : ""}`,
                    color: 0xeab308,
                    timestamp: new Date().toISOString()
                }]
            }).catch(() => {});

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // =============================================================
        // POST /api/discord/priority — Update ticket priority
        // =============================================================
        if (req.method === "POST" && url === "/api/discord/priority") {
            const data = await parseBody(req);
            const { channelId, priority } = data;

            if (!channelId || !/^\d+$/.test(channelId)) {
                res.writeHead(400, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Invalid channelId" }));
                return;
            }

            const ticket = opendiscord.tickets.get(channelId);
            if (!ticket) {
                res.writeHead(404, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ success: false, error: "Ticket not found" }));
                return;
            }

            // Priority mapping string -> opendiscord priority ID
            let numPriority = "opendiscord:normal";
            const prioStr = String(priority || "").toUpperCase();
            if (prioStr === "NONE") numPriority = "opendiscord:none";
            else if (prioStr === "VERY_LOW" || prioStr === "0") numPriority = "opendiscord:very-low";
            else if (prioStr === "LOW" || prioStr === "1") numPriority = "opendiscord:low";
            else if (prioStr === "MEDIUM" || prioStr === "NORMAL" || prioStr === "2") numPriority = "opendiscord:normal";
            else if (prioStr === "HIGH" || prioStr === "3") numPriority = "opendiscord:high";
            else if (prioStr === "VERY_HIGH" || prioStr === "4") numPriority = "opendiscord:very-high";
            else if (prioStr === "URGENT" || prioStr === "5") numPriority = "opendiscord:urgent";

            const prioData = ticket.get("opendiscord:priority");
            if (prioData) (prioData as any).value = numPriority;

            // Do NOT send a manual "priority changed" message here — the
            // Open Ticket core reacts to the mutation above and posts its
            // own notification into the channel. Sending here caused a
            // duplicate in Discord AND a duplicate audit row via the
            // messageCreate listener.

            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // (The earlier `POST /api/discord/typing` handler already matches
        // this route — the previous second copy here was unreachable.)

        // =============================================================
        // GET /api/health
        // =============================================================
        if (req.method === "GET" && url === "/api/health") {
            const ticketCount = opendiscord.tickets.getAll().length;
            // Report the GATEWAY state, not merely "this HTTP server answered".
            // The orchestrator gates its outbound queue on this: while the
            // bot is disconnected from Discord the plugin's HTTP server keeps
            // serving happily, so an unconditional "OK" told the orchestrator
            // the provider was fine. It then never marked Discord DOWN, never
            // emitted a reconnect, and queued replies sat out their full
            // backoff (minutes) instead of going out the moment the bot
            // returned.
            const ready = discordClient?.isReady?.() === true;
            res.writeHead(ready ? 200 : 503, { "Content-Type": "application/json" });
            res.end(JSON.stringify({
                status: ready ? "OK" : "DISCONNECTED",
                gateway: discordClient?.ws?.status ?? null,
                ping: ready ? Math.round(discordClient.ws.ping) : null,
                tickets: ticketCount,
                port: BRIDGE_PORT
            }));
            return;
        }

        // 404
        res.writeHead(404, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "Not Found" }));

    } catch (err: any) {
        opendiscord.log(`[Bridge] Error: ${err.message}`, "plugin");
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ success: false, error: err.message }));
    }
});

server.listen(BRIDGE_PORT, () => {
    opendiscord.log(`[Bridge] HTTP API listening on port ${BRIDGE_PORT} — reading from Open Ticket native API`, "plugin");
});

// Graceful shutdown: give in-flight requests a chance to finish and
// stop the outbox drainer so SIGTERM (docker stop) exits cleanly
// instead of getting SIGKILL'd 10s later with pending audits in RAM.
function shutdown(signal: string) {
    opendiscord.log(`[Bridge] ${signal} received — closing HTTP server`, "plugin");
    clearInterval(outboxInterval);
    server.close(() => {
        httpAgent.destroy();
        httpsAgent.destroy();
    });
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

// =====================================================================
// DISCORD BOT EVENT LISTENERS FOR NATIVE DISCORD ACTIONS
// =====================================================================
// Message backlog buffered per ticket channel — replayed to the
// orchestrator on channelDelete so we can reconstruct the transcript
// even if the audit landed after the channel disappeared. Capped so
// long-lived channels (or forgotten ones the delete event never fired
// for) can't grow the map unbounded.
const MESSAGE_CACHE_MAX_CHANNELS = 200;
const messageCache = new Map<string, any[]>();
function rememberMessage(channelId: string, msg: any) {
    let list = messageCache.get(channelId);
    if (!list) {
        // LRU-ish trim: if we're at the cap, drop the oldest entry.
        // Map iteration order is insertion order, so the first key IS
        // the least-recently-added channel.
        if (messageCache.size >= MESSAGE_CACHE_MAX_CHANNELS) {
            const oldest = messageCache.keys().next().value;
            if (oldest !== undefined) messageCache.delete(oldest);
        }
        list = [];
        messageCache.set(channelId, list);
    }
    list.push(msg);
    if (list.length > 100) list.shift();
}
let listenersRegistered = false;

const checkClientInterval = setInterval(() => {
    try {
        const discordClient = opendiscord.client.client;
        if (discordClient && !listenersRegistered) {
            listenersRegistered = true;
            clearInterval(checkClientInterval);

            opendiscord.log("[Bridge Audit] ✅ DISCORD NATIVE LISTENERS REGISTERED SUCCESSFULLY!", "plugin");
            
            // Cache messages sent in Discord ticket channels and notify Spring Boot real-time stream
            discordClient.on("messageCreate", (message: any) => {
                try {
                    if (!message || !message.channel) return;
                    const chId = message.channel.id;
                    const guildId = message.guild?.id || (process.env.TENANT_ID || "");
                    const parts = buildParts(message);
                    if (parts.length === 0) return;

                    const msgObj = {
                        id: message.id,
                        senderId: message.author?.id || "UNKNOWN",
                        senderUsername: message.author?.username || "Usuario",
                        senderType: message.author?.bot ? "STAFF" : "CLIENT",
                        parts,
                        createdAt: message.createdAt ? message.createdAt.toISOString() : new Date().toISOString()
                    };

                    rememberMessage(chId, msgObj);

                    // Send live webhook event to Spring Boot backend for SSE push to browser
                    if (!message.author?.bot) {
                        const postData = {
                            // Discord's snowflake. The orchestrator stores this
                            // as the per-channel sync cursor; omitting it made
                            // the backend mint a random UUID instead, which then
                            // got fed back to Discord as "?after=<uuid>" and
                            // silently broke every offline catch-up.
                            id: msgObj.id,
                            tenantId: guildId,
                            ticketId: chId,
                            senderId: msgObj.senderId,
                            senderUsername: msgObj.senderUsername,
                            senderType: msgObj.senderType,
                            parts
                        };

                        postJson(`${ORCHESTRATOR_URL}/api/v1/tickets/webhook/message`, postData)
                            .catch(e => console.error(`[Bridge messageCreate Error] Failed to send webhook: ${e?.message ?? e}`));
                    }
                } catch (e) {
                    console.error("[Bridge messageCreate Error]", e);
                }
            });

            // Listen to Discord "typingStart" and forward it to the orchestrator
            // so the panel can show "<customer> is typing…" in real time.
            // Debounced per (channel, user) to survive Discord's own resend
            // cadence (~10s while the user keeps typing).
            const typingDebounce = new Map<string, number>();
            const TYPING_DEBOUNCE_MS = 3_000;
            // Sweep stale debounce entries so this map does not accumulate one
            // entry per unique (channel, user) pair for the process lifetime.
            // Entries older than 10x the debounce window will never suppress
            // anything again — safe to drop.
            const TYPING_DEBOUNCE_TTL_MS = TYPING_DEBOUNCE_MS * 10;
            setInterval(() => {
                const cutoff = Date.now() - TYPING_DEBOUNCE_TTL_MS;
                for (const [key, ts] of typingDebounce) {
                    if (ts < cutoff) typingDebounce.delete(key);
                }
            }, TYPING_DEBOUNCE_TTL_MS).unref();

            discordClient.on("typingStart", (typing: any) => {
                try {
                    const channelId = typing?.channelId || typing?.channel?.id;
                    const userId = typing?.userId || typing?.user?.id;
                    if (!channelId || !userId) return;

                    const user = typing?.user;
                    if (user && user.bot) return;

                    if (!opendiscord.tickets.get(channelId)) return;

                    const key = `${channelId}|${userId}`;
                    const now = Date.now();
                    const last = typingDebounce.get(key) ?? 0;
                    if (now - last < TYPING_DEBOUNCE_MS) return;
                    typingDebounce.set(key, now);

                    const username = user?.username || typing?.member?.displayName || userId;
                    const guildId = typing?.guild?.id || typing?.channel?.guild?.id || (process.env.TENANT_ID || "");
                    const payload = {
                        tenantId: guildId,
                        ticketId: channelId,
                        participantId: userId,
                        participantName: username,
                        role: "CLIENT"
                    };

                    postJson(`${ORCHESTRATOR_URL}/api/v1/tickets/webhook/typing`, payload)
                        .catch((e) => console.warn(`[Bridge Typing] delivery failed for ${channelId}: ${e?.message ?? e}`));
                } catch (e: any) {
                    console.error("[Bridge typingStart Error]", e?.message ?? e);
                }
            });

            // Listen to Discord interactions (button clicks, claims, unclaims,
            // priority dropdowns, etc.). Fires a coarse TICKET_UPDATED so the
            // web panel refetches — the frontend ignores the payload body and
            // just re-fetches list + selected ticket.
            //
            // Bumped the debounce to 800ms because OpenTicket's internal state
            // (claimed/closed flags) can trail the Discord interaction by
            // 500-700ms; firing too early makes the refetch see stale data.
            discordClient.on("interactionCreate", (interaction: any) => {
                if (!interaction || !interaction.channelId) return;
                const chId = interaction.channelId;
                const guildId = interaction.guildId || (process.env.TENANT_ID || "");
                const staffUsername = interaction.user?.username || "Staff";

                setTimeout(async () => {
                    const eventPayload = {
                        tenantId: guildId,
                        ticketId: chId,
                        eventType: "TICKET_UPDATED",
                        action: "INTERACTION",
                        staffUsername
                    };
                    // Same retry ladder as audit — 1s / 3s / 9s. Live events are
                    // less critical than audits (the next interaction re-triggers
                    // a refetch anyway), so we don't spill to the outbox; if all
                    // three attempts fail we just log and drop.
                    const backoffs = [0, 1_000, 3_000, 9_000];
                    for (let i = 0; i < backoffs.length; i++) {
                        if (backoffs[i] > 0) await sleep(backoffs[i]);
                        try {
                            await postJson(`${ORCHESTRATOR_URL}/api/v1/tickets/webhook/event`, eventPayload);
                            if (i > 0) console.log(`[Bridge Event] TICKET_UPDATED delivered for ${chId} on attempt ${i + 1}`);
                            return;
                        } catch (e: any) {
                            console.error(`[Bridge Event] attempt ${i + 1} failed for ${chId}: ${e?.message ?? e}`);
                        }
                    }
                    console.warn(`[Bridge Event] TICKET_UPDATED for ${chId} dropped after 4 attempts (panel will resync on next interaction)`);
                }, 800);
            });

            // On Channel Deletion, send soft-delete audit payload with all cached messages.
            // Uses the same retry + outbox path as sendAuditWebhookToOrchestrator so a
            // temporary orchestrator outage during a channel purge does not lose audits.
            // New ticket channel created (by an OpenTicket panel button, a
            // slash command, or any flow OpenTicket manages). Fire a coarse
            // TICKET_UPDATED so the panel list refreshes and picks up the new
            // ticket without needing a manual reload.
            discordClient.on("channelCreate", async (channel: any) => {
                if (!channel || !channel.id) return;
                // OpenTicket registers the ticket asynchronously right after
                // creating the channel — give it a beat to index before we
                // check ownership. Without the wait, tickets.get returns null
                // and the event is silently dropped.
                await sleep(600);
                const ticket = opendiscord.tickets.get(channel.id);
                if (!ticket) return;

                const guildId = channel.guild?.id || (process.env.TENANT_ID || "");
                const eventPayload = {
                    eventType: "TICKET_UPDATED",
                    tenantId: guildId,
                    ticketId: channel.id,
                    action: "OPEN",
                    staffUsername: null
                };
                postJson(`${ORCHESTRATOR_URL}/api/v1/tickets/webhook/event`, eventPayload)
                    .catch(e => console.warn(`[Bridge Event] TICKET_CREATED (via UPDATED) delivery failed for ${channel.id}: ${e?.message ?? e}`));
            });

            discordClient.on("channelDelete", async (channel: any) => {
                if (!channel || !channel.id) return;

                const channelName = channel.name || `channel-${channel.id}`;
                opendiscord.log(`[Bridge Audit] 🗑️ Channel #${channelName} (${channel.id}) deleted natively in Discord — Sending audit webhook`, "plugin");

                const guildId = channel.guild?.id || (process.env.TENANT_ID || "");
                const cachedMsgs = messageCache.get(channel.id) || [];

                const auditPayload = {
                    eventType: "DELETED",
                    tenantId: guildId,
                    ticketId: channel.id,
                    creatorId: "DISCORD-USER",
                    creatorUsername: channelName,
                    title: channelName,
                    priority: "MEDIUM",
                    formAnswers: "Ticket procesado nativamente en Discord",
                    reason: "Canal eliminado nativamente en Discord",
                    actorUsername: "Discord Staff / User",
                    messages: cachedMsgs
                };

                const backoffs = [0, 1_000, 3_000, 9_000];
                let delivered = false;
                for (let i = 0; i < backoffs.length && !delivered; i++) {
                    if (backoffs[i] > 0) await sleep(backoffs[i]);
                    try {
                        await postJson(`${ORCHESTRATOR_URL}/api/v1/tickets/webhook/audit`, auditPayload);
                        delivered = true;
                        if (i > 0) console.log(`[Bridge Audit] channelDelete audit delivered for ${channel.id} on attempt ${i + 1}`);
                    } catch (e: any) {
                        console.error(`[Bridge Audit] channelDelete attempt ${i + 1} failed for ${channel.id}: ${e?.message ?? e}`);
                    }
                }
                if (!delivered) outboxWrite(auditPayload);

                messageCache.delete(channel.id);
            });
        }
    } catch (e) {
        console.error("[Bridge Event Listener Error]", e);
    }
}, 1000);
