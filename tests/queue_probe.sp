// Exercise the production FIFO and ACK code in memory. No socket or SQL activity.
#include <sourcemod>
#define AskPluginLoad2 UnusedLoad
#define OnPluginStart UnusedStart
#define OnPluginEnd UnusedEnd
#define OnConfigsExecuted UnusedConfigs
#define OnMapStart UnusedMapStart
#define OnMapEnd UnusedMapEnd
#define OnGameFrame UnusedFrame
#include "../sourcemod/scripting/plugin_statistics.sp"
#undef OnPluginStart

void Check(bool passed, const char[] label)
{
    if (!passed) SetFailState("Queue probe failed: %s", label);
}

void Enqueue(int start, int end)
{
    char value[12];
    for (int i = start; i < end; i++)
    {
        IntToString(i, value, sizeof(value));
        Check(QueueRecord(PluginStatsRecord_Event, "probe", "fixture", value, ""), "enqueue");
    }
}

void CheckOrder(int start, int count)
{
    Check(g_QueueCount == count, "size");
    PluginStatsRecord item;
    for (int i = 0; i < count; i++)
    {
        g_Queue.GetArray((g_QueueHead + i) % g_Queue.Length, item);
        Check(StringToInt(item.Message) == start + i, "order");
    }
}

void Pin(int id, int count)
{
    g_PendingBatchId = id;
    g_AwaitingAck = true;
    g_InflightCount = count;
}

public void OnPluginStart()
{
    g_Queue = new ArrayList(sizeof(PluginStatsRecord));
    g_Enabled = CreateConVar("sm_stats_fifo_probe_enabled", "1");
    g_ServerId = CreateConVar("sm_stats_fifo_probe_name", "probe");
    g_QueueMax = CreateConVar("sm_stats_fifo_probe_limit", "64");
    g_FlushFramePending = true; // suppress transport wakeups
    Enqueue(0, 32);
    Pin(1, 17);
    HandleResponse("{\"type\":\"ack\",\"batch_id\":1,\"accepted\":17,\"executed\":17,\"db_errors\":0}");
    CheckOrder(17, 15);
    Enqueue(32, 49);
    Pin(2, 22);
    Enqueue(49, 81); // grow a wrapped queue while its prefix is in flight
    Check(!QueueRecord(PluginStatsRecord_Event, "probe", "fixture", "", ""), "limit");
    CheckOrder(17, 64);
    RequeueInflight();
    Pin(3, 22);
    HandleResponse("{\"type\":\"ack\",\"batch_id\":2,\"accepted\":22,\"executed\":22,\"db_errors\":0}");
    CheckOrder(17, 64);
    HandleResponse("{\"type\":\"ack\",\"batch_id\":3,\"accepted\":0,\"executed\":0,\"db_errors\":0}");
    CheckOrder(39, 42);
    Pin(4, 42);
    HandleResponse("{\"type\":\"ack\",\"batch_id\":4,\"accepted\":42,\"executed\":42,\"db_errors\":0}");
    CheckOrder(81, 0);
    Check(g_QueueHead == 0 && !g_InflightCount && !g_AwaitingAck, "empty state");
    PrintToServer("[StatsQueueProbe] PASS: growth, wrap, backpressure, retry, stale ACK and drain");
}
