using Mastonet.Entities;
using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Http;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using static Mastonet.TimelineWebSocketStreaming;

namespace Mastonet;

public class TimelineWebSocketStreaming : TimelineHttpStreaming
{
    private ClientWebSocket? socket;
    readonly Task<InstanceV2> instanceGetter;
    private const int receiveChunkSize = 512;
    private static readonly TimeSpan reconnectDelay = TimeSpan.FromSeconds(1);
    private volatile bool stopRequested;

    public TimelineWebSocketStreaming(StreamingType type, string? param, string instance, Task<InstanceV2> instanceGetter, string? accessToken)
        : this(type, param, instance, instanceGetter, accessToken, DefaultHttpClient.Instance) { }
    public TimelineWebSocketStreaming(StreamingType type, string? param, string instance, Task<InstanceV2> instanceGetter, string? accessToken, HttpClient client)
        : base(type, param, instance, accessToken, client)
    {
        this.instanceGetter = instanceGetter;
    }

    public override async Task Start()
    {
        var instance = await instanceGetter;
        var url = instance?.Configuration?.Urls?.Streaming;

        if (url == null)
        {
            // websocket disabled, fallback to http streaming
            await base.Start();
            return;
        }

        url += "/api/v1/streaming?access_token=" + accessToken;

        switch (streamingType)
        {
            case StreamingType.User:
                url += "&stream=user";
                break;
            case StreamingType.Public:
                url += "&stream=public";
                break;
            case StreamingType.PublicLocal:
                url += "&stream=public:local";
                break;
            case StreamingType.Hashtag:
                url += "&stream=hashtag&tag=" + param;
                break;
            case StreamingType.HashtagLocal:
                url += "&stream=hashtag:local&tag=" + param;
                break;
            case StreamingType.List:
                url += "&stream=list&list=" + param;
                break;
            case StreamingType.Direct:
                url += "&stream=direct";
                break;
            default:
                throw new NotImplementedException();
        }

        stopRequested = false;

        while (!stopRequested)
        {
            var ws = new ClientWebSocket();
            socket = ws;
            try
            {
                await ws.ConnectAsync(new Uri(url), CancellationToken.None);
                await ReceiveLoopAsync(ws);
            }
            catch (Exception ex) when (ex is WebSocketException or ObjectDisposedException or OperationCanceledException)
            {
                // Connection dropped (or aborted by Stop); fall through to the reconnect decision.
            }
            finally
            {
                if (ReferenceEquals(socket, ws))
                {
                    socket = null;
                }
                ws.Dispose();
            }

            if (stopRequested || !ReconnectStreamOnDisconnect)
            {
                break;
            }

            await Task.Delay(reconnectDelay);
        }

        this.Stop();
    }

    private async Task ReceiveLoopAsync(ClientWebSocket ws)
    {
        byte[] buffer = new byte[receiveChunkSize];
        using var ms = new MemoryStream();
        while (ws.State == WebSocketState.Open)
        {
            var result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);

            if (result.MessageType == WebSocketMessageType.Close)
            {
                break;
            }

            ms.Write(buffer, 0, result.Count);

            if (result.EndOfMessage)
            {
                var messageStr = Encoding.UTF8.GetString(ms.ToArray());

#if NET6_0_OR_GREATER
                var message = JsonSerializer.Deserialize(messageStr, TimelineMessageContext.Default.TimelineMessage);
#else
var message = JsonSerializer.Deserialize<TimelineMessage>(messageStr);
#endif
                if (message != null)
                {
                    SendEvent(message.Event, message.Payload);
                }

                ms.SetLength(0);
            }
        }
    }

    internal class TimelineMessage
    {
        [JsonPropertyName("event")]
        public string Event { get; set; } = default!;

        [JsonPropertyName("payload")]
        public string Payload { get; set; } = default!;
    }

    public override void Stop()
    {
        stopRequested = true;

        var s = socket;
        socket = null;
        // Abort unblocks a pending ReceiveAsync in any state; Start's finally disposes the socket.
        s?.Abort();

        base.Stop();
    }
}

[JsonSerializable(typeof(TimelineMessage), GenerationMode = JsonSourceGenerationMode.Metadata)]
internal partial class TimelineMessageContext : JsonSerializerContext
{
}