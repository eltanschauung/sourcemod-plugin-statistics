/** One socket, one authenticated session and at most one unacknowledged batch. */
#define PLUGIN_STATS_RECORD_JSON_MAX 8192
#define PLUGIN_STATS_CONNECT_TIMEOUT 10.0
#define PLUGIN_STATS_ACK_TIMEOUT 45.0

bool g_HandshakeReady = false;
bool g_FlushFramePending = false;
int g_TransportGeneration = 0;
float g_TransportDeadline = 0.0;
float g_ReconnectDelay = 2.0;
Handle g_TransportWatchdog = null;

#include "response_parser.sp"

void ConnectSocket()
{
    if (g_Enabled == null || !g_Enabled.BoolValue || g_Connected || g_Connecting || g_ReconnectTimer != null) { return; }
    if (g_TransportWatchdog == null)
    {
        g_TransportWatchdog = CreateTimer(1.0, Timer_TransportWatchdog, _, TIMER_REPEAT);
    }
    if (GetFeatureStatus(FeatureType_Native, "Socket.Connect") != FeatureStatus_Available)
    {
        LogError("Socket extension is unavailable; statistics will remain queued");
        ScheduleReconnect();
        return;
    }
    DisconnectSocket();
    char host[128];
    g_Host.GetString(host, sizeof(host));
    g_Socket = new Socket(SOCKET_TCP, Socket_OnError);
    if (g_Socket == null) { ScheduleReconnect(); return; }
    g_Socket.SetOption(SocketKeepAlive, 1);
    g_Socket.SetOption(SocketSendBuffer, 65536);
    g_Socket.SetOption(SocketReceiveBuffer, 65536);
    g_Connecting = true;
    g_TransportDeadline = GetEngineTime() + PLUGIN_STATS_CONNECT_TIMEOUT;
    g_Socket.Connect(Socket_OnConnected, Socket_OnReceive, Socket_OnDisconnected, host, g_Port.IntValue);
}

void DisconnectSocket()
{
    RequeueInflight();
    g_TransportGeneration++;
    g_FlushFramePending = false;
    g_Connecting = false;
    g_Connected = false;
    g_HandshakeReady = false;
    g_TransportDeadline = 0.0;
    g_RecvBufferLength = 0;
    g_RecvBuffer[0] = '\0';
    Socket old = g_Socket;
    g_Socket = null; // Retire ownership before extension callbacks can run.
    if (old != null) { delete old; }
}

void ScheduleReconnect()
{
    if (g_ReconnectTimer == null && g_Enabled != null && g_Enabled.BoolValue)
    {
        g_ReconnectTimer = CreateTimer(g_ReconnectDelay + GetRandomFloat(0.0, 1.0), Timer_Reconnect);
        g_ReconnectDelay *= 2.0;
        if (g_ReconnectDelay > 30.0) { g_ReconnectDelay = 30.0; }
    }
}

public Action Timer_Reconnect(Handle timer)
{
    if (timer != g_ReconnectTimer) { return Plugin_Stop; }
    g_ReconnectTimer = null;
    ConnectSocket();
    return Plugin_Stop;
}

void StopTransportWatchdog()
{
    CancelTimer(g_TransportWatchdog);
}

public Action Timer_TransportWatchdog(Handle timer)
{
    if (timer != g_TransportWatchdog) { return Plugin_Stop; }
    if (g_TransportDeadline > 0.0 && GetEngineTime() >= g_TransportDeadline)
    {
        LogError("statistics transport timeout; retaining records for retry");
        DisconnectSocket();
        ScheduleReconnect();
    }
    return Plugin_Continue;
}

public void Socket_OnConnected(Socket socket, any data)
{
    if (socket != g_Socket || !g_Connecting) { return; }
    g_Connecting = false;
    g_Connected = true;
    g_HandshakeReady = false;
    g_TransportDeadline = GetEngineTime() + PLUGIN_STATS_CONNECT_TIMEOUT;
    char serverId[PLUGIN_STATS_SERVER_ID_MAX];
    char escapedServerId[256];
    BuildServerId(serverId, sizeof(serverId));
    JsonEscape(serverId, escapedServerId, sizeof(escapedServerId));
    char auth[256];
    char escapedAuth[512];
    char authField[544];
    g_AuthToken.GetString(auth, sizeof(auth));
    // Match the configured token literally; the Rust service does not trim it.
    if (auth[0])
    {
        JsonEscape(auth, escapedAuth, sizeof(escapedAuth));
        Format(authField, sizeof(authField), ",\"auth\":\"%s\"", escapedAuth);
    }
    char serverName[256];
    char escapedServerName[512];
    ConVar hostname = FindConVar("hostname");
    if (hostname != null) { hostname.GetString(serverName, sizeof(serverName)); }
    JsonEscape(serverName, escapedServerName, sizeof(escapedServerName));
    char hello[1536];
    int length = Format(hello, sizeof(hello),
        "{\"type\":\"hello\",\"service\":\"plugin_statistics\",\"proto\":2,\"server_id\":\"%s\",\"server_name\":\"%s\",\"ts\":%d%s}\n",
        escapedServerId, escapedServerName, GetTime(), authField);
    socket.Send(hello, length);
    // Do not send records until hello_ack, even when TCP connect succeeded.
}

public void Socket_OnDisconnected(Socket socket, any data)
{
    if (socket != g_Socket) { return; }
    DisconnectSocket();
    ScheduleReconnect();
}

public void Socket_OnError(Socket socket, const int errorType, const int errorNum, any data)
{
    if (socket != g_Socket) { return; }
    LogError("statistics socket error type=%d errno=%d", errorType, errorNum);
    DisconnectSocket();
    ScheduleReconnect();
}

public void Socket_OnReceive(Socket socket, const char[] receiveData, const int dataSize, any data)
{
    if (socket != g_Socket || dataSize <= 0) { return; }
    int generation = g_TransportGeneration;
    // Stream complete lines without truncating them or retaining a mutable cursor
    // across callbacks. One network read may contain many complete responses.
    for (int i = 0; i < dataSize; i++)
    {
        if (generation != g_TransportGeneration || socket != g_Socket) { return; }
        if (receiveData[i] == '\0' || g_RecvBufferLength >= PLUGIN_STATS_RECV_LINE_MAX - 1)
        {
            LogError("invalid or oversized statistics response");
            DisconnectSocket();
            ScheduleReconnect();
            return;
        }
        if (receiveData[i] == '\n')
        {
            char line[PLUGIN_STATS_RECV_LINE_MAX];
            g_RecvBuffer[g_RecvBufferLength] = '\0';
            strcopy(line, sizeof(line), g_RecvBuffer);
            g_RecvBufferLength = 0;
            g_RecvBuffer[0] = '\0';
            TrimString(line);
            if (line[0]) { HandleResponse(line); }
        }
        else { g_RecvBuffer[g_RecvBufferLength++] = receiveData[i]; }
    }
}

void HandleResponse(const char[] line)
{
    StatsResponse response;
    if (!Response_Parse(line, response))
    {
        LogError("malformed statistics response; reconnecting without discarding records");
        DisconnectSocket();
        ScheduleReconnect();
        return;
    }
    if (response.Kind == 1)
    {
        if (!g_Connected || g_HandshakeReady) { return; }
        g_HandshakeReady = true;
        g_TransportDeadline = 0.0;
        ScheduleTransportFlush();
    }
    else if (response.Kind == 2)
    {
        // A duplicate/late ACK does not own the current batch and cannot release it.
        if (!g_AwaitingAck || !response.HasBatchId || response.BatchId != g_PendingBatchId) { return; }
        if (!response.HasDbErrors || !response.HasAccepted || !response.HasExecuted
            || response.DbErrors != 0 || response.Accepted != response.Executed
            || response.Accepted > g_Inflight.Length)
        {
            LogError("statistics backend did not confirm the complete batch");
            DisconnectSocket();
            ScheduleReconnect();
            return;
        }
        g_AwaitingAck = false;
        g_PendingBatchId = 0;
        g_TransportDeadline = 0.0;
        g_ReconnectDelay = 2.0;
        g_Inflight.Clear();
        ScheduleTransportFlush();
    }
    else if (response.Kind == 3)
    {
        if (response.HasBatchId && (!g_AwaitingAck || response.BatchId != g_PendingBatchId)) { return; }
        LogError("statistics backend rejected a request; retaining it for retry");
        DisconnectSocket();
        ScheduleReconnect();
    }
}

void ScheduleTransportFlush()
{
    if (g_FlushFramePending) { return; }
    g_FlushFramePending = true;
    RequestFrame(Frame_TransportFlush, g_TransportGeneration);
}

public void Frame_TransportFlush(any generation)
{
    if (generation != g_TransportGeneration) { return; }
    g_FlushFramePending = false;
    FlushQueue();
}

void FlushQueue()
{
    if (g_Enabled == null || !g_Enabled.BoolValue || g_Queue == null || g_AwaitingAck) { return; }
    if (!g_Connected || !g_HandshakeReady || g_Socket == null) { ConnectSocket(); return; }
    if (g_DroppedEvents > 0 && g_Queue.Length < g_QueueMax.IntValue)
    {
        char message[128];
        Format(message, sizeof(message), "dropped=%d|queue_limit=%d", g_DroppedEvents, g_QueueMax.IntValue);
        if (QueueRecord(PluginStatsRecord_Event, "plugin_statistics", "statistics_dropped", message, "")) { g_DroppedEvents = 0; }
    }
    if (g_Queue.Length == 0) { return; }
    char output[PLUGIN_STATS_BATCH_JSON_MAX];
    char encoded[PLUGIN_STATS_RECORD_JSON_MAX];
    int batchId = g_NextBatchId++;
    if (g_NextBatchId <= 0) { g_NextBatchId = 1; }
    int position = Format(output, sizeof(output),
        "{\"type\":\"stats_batch\",\"batch_id\":%d,\"sent_at\":%d,\"events\":[", batchId, GetTime());
    int batchMax = g_BatchMax.IntValue;
    int sent = 0;
    g_Inflight.Clear();
    PluginStatsRecord record;
    for (int i = 0; i < g_Queue.Length && sent < batchMax; i++)
    {
        g_Queue.GetArray(i, record);
        int length = AppendRecordJson(encoded, sizeof(encoded), record);
        if (length <= 0 || length >= sizeof(encoded) - 1)
        {
            LogError("statistics record exceeds its encoding bound; record retained");
            break;
        }
        // Reserve the separator, closing array/object, newline and terminator.
        if (position + length + (sent > 0 ? 1 : 0) + 4 > sizeof(output)) { break; }
        if (sent > 0) { output[position++] = ','; }
        strcopy(output[position], sizeof(output) - position, encoded);
        position += length;
        g_Inflight.PushArray(record);
        sent++;
    }
    if (sent == 0) { return; }
    position += Format(output[position], sizeof(output) - position, "]}\n");
    // Transfer ownership BEFORE Send: errors can be delivered synchronously.
    int remaining = g_Queue.Length - sent;
    for (int i = 0; i < remaining; i++)
    {
        g_Queue.GetArray(i + sent, record);
        g_Queue.SetArray(i, record);
    }
    g_Queue.Resize(remaining);
    g_AwaitingAck = true;
    g_PendingBatchId = batchId;
    g_TransportDeadline = GetEngineTime() + PLUGIN_STATS_ACK_TIMEOUT;
    int generation = g_TransportGeneration;
    g_Socket.Send(output, position);
    if (generation == g_TransportGeneration && g_Debug.BoolValue)
    {
        LogMessage("sent statistics batch=%d records=%d bytes=%d remaining=%d", batchId, sent, position, g_Queue.Length);
    }
}

int AppendRecordJson(char[] output, int maxlen, PluginStatsRecord record)
{
    char recordType[16];
    char eventId[256], sessionKey[256], serverId[256], serverName[512];
    char mapName[256], gamemode[128], sourcePlugin[128], eventName[128], message[1024], endReason[96];
    JsonEscape(record.EventId, eventId, sizeof(eventId));
    JsonEscape(record.SessionKey, sessionKey, sizeof(sessionKey));
    JsonEscape(record.ServerId, serverId, sizeof(serverId));
    JsonEscape(record.ServerName, serverName, sizeof(serverName));
    JsonEscape(record.MapName, mapName, sizeof(mapName));
    JsonEscape(record.Gamemode, gamemode, sizeof(gamemode));
    JsonEscape(record.SourcePlugin, sourcePlugin, sizeof(sourcePlugin));
    JsonEscape(record.EventName, eventName, sizeof(eventName));
    JsonEscape(record.Message, message, sizeof(message));
    JsonEscape(record.EndReason, endReason, sizeof(endReason));
    GetRecordTypeName(record.Type, recordType, sizeof(recordType));
    return Format(output, maxlen,
        "{\"record_type\":\"%s\",\"event_id\":\"%s\",\"server_id\":\"%s\",\"server_name\":\"%s\",\"occurred_at\":%d,\"host_port\":%d,\"map_session_id\":\"%s\",\"map_name\":\"%s\",\"gamemode\":\"%s\",\"source_plugin\":\"%s\",\"event_name\":\"%s\",\"message\":\"%s\",\"server_tick\":%d,\"tick_interval_seconds\":%.9f,\"expected_tickrate\":%.3f,\"observed_tickrate\":%.3f,\"session_started_at\":%d,\"session_ended_at\":%d,\"session_sample_count\":%d,\"session_average_tickrate\":%.3f,\"session_minimum_tickrate\":%.3f,\"end_reason\":\"%s\"}",
        recordType, eventId, serverId, serverName, record.OccurredAt, record.HostPort,
        sessionKey, mapName, gamemode, sourcePlugin, eventName, message, record.ServerTick,
        record.TickInterval, record.ExpectedTickrate, record.ObservedTickrate,
        record.SessionStartedAt, record.SessionEndedAt, record.SessionSampleCount,
        record.SessionAverageTickrate, record.SessionMinimumTickrate, endReason);
}

void GetRecordTypeName(PluginStatsRecordType type, char[] output, int maxlen)
{
    switch (type)
    {
        case PluginStatsRecord_SessionStart: { strcopy(output, maxlen, "session_start"); return; }
        case PluginStatsRecord_SessionEnd: { strcopy(output, maxlen, "session_end"); return; }
        case PluginStatsRecord_TickSample: { strcopy(output, maxlen, "tick_sample"); return; }
    }
    strcopy(output, maxlen, "event");
}

void RequeueInflight()
{
    g_AwaitingAck = false;
    g_PendingBatchId = 0;
    if (g_Inflight == null || g_Queue == null || g_Inflight.Length == 0) { return; }
    int prefix = g_Inflight.Length;
    int queued = g_Queue.Length;
    g_Queue.Resize(queued + prefix);
    PluginStatsRecord record;
    for (int i = queued - 1; i >= 0; i--)
    {
        g_Queue.GetArray(i, record);
        g_Queue.SetArray(i + prefix, record);
    }
    for (int i = 0; i < prefix; i++)
    {
        g_Inflight.GetArray(i, record);
        g_Queue.SetArray(i, record);
    }
    g_Inflight.Clear();
}

void BuildServerId(char[] output, int maxlen)
{
    g_ServerId.GetString(output, maxlen);
    TrimString(output);
    if (output[0]) { return; }
    char hostname[96];
    ConVar hostnameCvar = FindConVar("hostname");
    if (hostnameCvar == null) { strcopy(hostname, sizeof(hostname), "unknown"); }
    else { hostnameCvar.GetString(hostname, sizeof(hostname)); }
    Format(output, maxlen, "%s:%d", hostname, g_HostPort);
}

void JsonEscape(const char[] input, char[] output, int maxlen)
{
    if (maxlen < 1) { return; }
    int write = 0;
    int inputLength = strlen(input);
    for (int read = 0; read < inputLength && write < maxlen - 1; read++)
    {
        int value = view_as<int>(input[read]) & 0xFF;
        if (value == '"' || value == '\\' || value == '\n' || value == '\r' || value == '\t')
        {
            if (write + 2 >= maxlen) { break; }
            output[write++] = '\\';
            if (value == '\n') { output[write++] = 'n'; }
            else if (value == '\r') { output[write++] = 'r'; }
            else if (value == '\t') { output[write++] = 't'; }
            else { output[write++] = input[read]; }
        }
        else if (value >= 128)
        {
            int count = value >= 0xC2 && value <= 0xDF ? 2 : (value >= 0xE0 && value <= 0xEF ? 3 : (value >= 0xF0 && value <= 0xF4 ? 4 : 0));
            bool valid = count > 0 && read + count <= inputLength;
            for (int j = 1; valid && j < count; j++)
            {
                int c = view_as<int>(input[read + j]) & 0xFF;
                valid = c >= 0x80 && c <= 0xBF;
            }
            if (valid)
            {
                int second = view_as<int>(input[read + 1]) & 0xFF;
                valid = !(value == 0xE0 && second < 0xA0) && !(value == 0xED && second > 0x9F)
                    && !(value == 0xF0 && second < 0x90) && !(value == 0xF4 && second > 0x8F);
            }
            if (!valid) { output[write++] = '?'; }
            else
            {
                if (write + count >= maxlen) { break; }
                for (int j = 0; j < count; j++) { output[write++] = input[read + j]; }
                read += count - 1;
            }
        }
        else if (value >= 32) { output[write++] = input[read]; }
    }
    output[write] = '\0';
}
