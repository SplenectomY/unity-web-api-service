using System;
using System.IO;
using UnityEngine;
using Newtonsoft.Json;
using System.Collections.Generic;
using System.Linq;
using UnityEngine.Networking;

namespace SplenSoft.Unity
{
    [Serializable]
    public class SerializedNetworkQueue : MonoBehaviourR3
    {
        private static UnityEventR3<Exception> _onException = new();
        public static IDisposable OnException(Action<Exception> x) => _onException.Subscribe(x);

        [field: SerializeField]
        private WebApiService Service { get; set; }

        [field: SerializeField]
        private float QueueProcessIntervalSeconds { get; set; } = 1f;

        [field: SerializeField]
        public int MaxConcurrentProcessing { get; set; } = 3;

        private float _queueProcessTimer;
        private HashSet<string> _busyGuids = new HashSet<string>();

        private int _queueLength = -1;
        private string _lastError;
        private List<string> _currentlyProcessingEndpoints = new();

        /// <summary>
        /// A request that keeps getting a 5xx response from the server is moved
        /// to the failed folder after this many attempts so it can no longer
        /// occupy a processing slot (it is tried again on the next app launch).
        /// </summary>
        [field: SerializeField]
        private int MaxServerErrorAttempts { get; set; } = 10;

        /// <summary>
        /// Upper limit of the exponential backoff between retries of one request.
        /// </summary>
        [field: SerializeField]
        private float MaxRetryBackoffSeconds { get; set; } = 600f;

        private const string FailedFolderName = "_failed";

        // In-memory only: a new app launch starts again with a clean slate
        private readonly Dictionary<string, int> _failureCounts = new();
        private readonly Dictionary<string, int> _serverErrorCounts = new();
        private readonly Dictionary<string, DateTime> _retryNotBefore = new();
        private bool _failedFolderRecovered;

        private string FolderPath => Path.Combine(
            Application.persistentDataPath,
            "WebApiService",
            $"{Service.Name}");

        private void Update()
        {
            _queueProcessTimer += Time.deltaTime;
            if (_queueProcessTimer >= QueueProcessIntervalSeconds)
            {
                _queueProcessTimer = 0f;
                TryProcessQueue();
            }
        }

        /// <summary>
        /// Return the number of requests currently in the queue. Returns -1 if the queue has not been processed yet.
        /// </summary>
        public int GetQueueLength()
        {
            return _queueLength;
        }

        public IReadOnlyList<string> GetCurrentlyProcessingEndpoints()
        {
            return _currentlyProcessingEndpoints.AsReadOnly();
        }

        /// <summary>
        /// Return the number of requests currently being processed.
        /// </summary>
        public int GetProcessingCount()
        {
            return _busyGuids.Count;
        }

        public string GetLastError()
        {
            return _lastError;
        }

        public async void EnqueuePostRequest(string endpoint, object postBody)
        {
            if (!Service.NameIsValid)
            {
                throw new Exception($"WebApiService Name '{Service.Name}' of object {Service.name} is invalid. Please remove any of the following characters: {new string(Path.GetInvalidFileNameChars())} and ensure the name is not empty or whitespace");
            }

            var guid = Guid.NewGuid().ToString();
            var ticks = DateTime.UtcNow.Ticks;
            string path = Path.Combine(FolderPath, $"{ticks}_{guid}");

            var postRequest = new SerializedRequest
            {
                Endpoint = endpoint,
                Body = postBody
            };

            if (!Directory.Exists(FolderPath))
            {
                Directory.CreateDirectory(FolderPath);
            }

            string json = JsonConvert.SerializeObject(postRequest);
            //Debug.Log($"Enqueuing post request to {endpoint} with body: {json} at path: {path}");

            await File.WriteAllTextAsync(path, json, _cancellationDestroy.Token);
            Log($"Enqueued post request to {endpoint} at {path}", LogLevel.Verbose);
            TryProcessQueue();
        }

        public async void EnqueueGetRequest(string endpoint, params (string, string)[] queryParameters)
        {
            if (!Service.NameIsValid)
            {
                throw new Exception($"WebApiService Name '{Service.Name}' of object {Service.name} is invalid. Please remove any of the following characters: {new string(Path.GetInvalidFileNameChars())} and ensure the name is not empty or whitespace");
            }

            var guid = Guid.NewGuid().ToString();
            var ticks = DateTime.UtcNow.Ticks;
            string path = Path.Combine(FolderPath, $"{ticks}_{guid}");

            var getRequest = new SerializedRequest
            {
                Endpoint = endpoint
            };

            foreach (var (key, value) in queryParameters)
            {
                getRequest.QueryParameters.Add(new KeyValuePair<string, string>(key, value));
            }

            if (!Directory.Exists(FolderPath))
            {
                Directory.CreateDirectory(FolderPath);
            }
            string json = JsonConvert.SerializeObject(getRequest);
            //Debug.Log($"Enqueuing get request to {endpoint} with query parameters: {json} at path: {path}");
            await File.WriteAllTextAsync(path, json, _cancellationDestroy.Token);
            Log($"Enqueued get request to {endpoint} at {path}", LogLevel.Verbose);
            TryProcessQueue();
        }

        private void TryProcessQueue()
        {
            try
            {
                // Check if we've hit max concurrent processing limit
                if (_busyGuids.Count >= MaxConcurrentProcessing)
                {
                    Log($"Max concurrent processing limit reached ({MaxConcurrentProcessing}). Waiting for slots to free up.", LogLevel.Verbose);
                    return;
                }

                if (!Directory.Exists(FolderPath))
                {
                    Directory.CreateDirectory(FolderPath);
                }

                RecoverFailedRequests();

                // Get all files in folder
                Log($"Checking for queued requests in {FolderPath}", LogLevel.Verbose);
                var files = Directory.GetFiles(FolderPath);
                _queueLength = files.Length;
                if (files.Length == 0)
                {
                    Log("No queued requests found.", LogLevel.Verbose);
                    return;
                }

                // Find all unhandled files (not currently being processed)
                var unhandledFiles = new List<(string path, DateTime creationTime, string guid)>();
                
                foreach (var file in files)
                {
                    // Extract GUID from filename (format: {ticks}_{guid})
                    string fileName = Path.GetFileName(file);
                    string[] parts = fileName.Split('_');
                    
                    if (parts.Length >= 2)
                    {
                        string guid = parts[1];
                        
                        if (_retryNotBefore.TryGetValue(guid, out var notBefore) &&
                            notBefore > DateTime.UtcNow)
                        {
                            Log($"Skipping request waiting to be retried: {file}", LogLevel.Verbose);
                        }
                        else if (!_busyGuids.Contains(guid))
                        {
                            var creationTime = File.GetCreationTime(file);
                            unhandledFiles.Add((file, creationTime, guid));
                            Log($"Found unhandled queued request: {file}", LogLevel.Verbose);
                        }
                        else
                        {
                            Log($"Skipping already processing request: {file}", LogLevel.Verbose);
                        }
                    }
                }

                if (unhandledFiles.Count == 0)
                {
                    Log("No unhandled requests found (all are currently being processed).", LogLevel.Verbose);
                    return;
                }

                // Sort by creation time and process as many as we can up to the max limit
                var sortedFiles = unhandledFiles.OrderBy(f => f.creationTime).ToList();
                int availableSlots = MaxConcurrentProcessing - _busyGuids.Count;
                int itemsToProcess = Math.Min(availableSlots, sortedFiles.Count);

                Log($"Processing {itemsToProcess} queued requests (Available slots: {availableSlots})", LogLevel.Verbose);

                for (int i = 0; i < itemsToProcess; i++)
                {
                    var (path, _, guid) = sortedFiles[i];
                    ProcessFile(path, guid);
                }
            }
            catch (Exception ex)
            {
                Debug.LogError($"Error checking network queue: {ex.Message}");
                Debug.LogException(ex);
                _onException?.Invoke(ex);
            }
        }

        /// <summary>
        /// Once per app launch, give requests that were parked in the failed
        /// folder another chance (for example after the server was fixed).
        /// </summary>
        private void RecoverFailedRequests()
        {
            if (_failedFolderRecovered)
            {
                return;
            }

            _failedFolderRecovered = true;
            var failedFolder = Path.Combine(FolderPath, FailedFolderName);

            if (!Directory.Exists(failedFolder))
            {
                return;
            }

            foreach (var file in Directory.GetFiles(failedFolder))
            {
                File.Move(file, Path.Combine(FolderPath, Path.GetFileName(file)));
            }
        }

        /// <summary>
        /// Delays the next attempt of a request: 2, 4, 8 ... seconds up to
        /// <see cref="MaxRetryBackoffSeconds"/>, so a failing request does not
        /// hit the server every second or hold a processing slot.
        /// </summary>
        private void ScheduleRetry(string guid)
        {
            _failureCounts.TryGetValue(guid, out var failures);
            failures++;
            _failureCounts[guid] = failures;

            double seconds = Math.Min(
                MaxRetryBackoffSeconds,
                Math.Pow(2, Math.Min(failures, 20)));

            _retryNotBefore[guid] = DateTime.UtcNow.AddSeconds(seconds);
        }

        private void ForgetRetryState(string guid)
        {
            _failureCounts.Remove(guid);
            _serverErrorCounts.Remove(guid);
            _retryNotBefore.Remove(guid);
        }

        private async void ProcessFile(string filePath, string guid)
        {
            // Mark this GUID as busy
            _busyGuids.Add(guid);
            
            string endpoint = null;

            try
            {
                // Deserialize the file into SerializedRequest
                Log($"Deserializing queued request: {filePath}", LogLevel.Verbose);
                var json = await File.ReadAllTextAsync(filePath, _cancellationDestroy.Token);

                // We can determine if it's a GET or POST request based on the presence of the "Body" property
                var request = JsonConvert.DeserializeObject<SerializedRequest>(json);
                endpoint = request.Endpoint;
                
                // Add endpoint to currently processing list
                _currentlyProcessingEndpoints.Add(endpoint);

                // Send the request
                Log($"Sending queued request to {request.Endpoint}", LogLevel.Verbose);

                UnityWebRequest response;

                if (request.Body != null)
                {
                    response = await Service.PostRequest(request.Endpoint, request.Body);
                }
                else
                {
                    var queryParamsArray = request.QueryParameters
                        .Select(kvp => (kvp.Key, kvp.Value))
                        .ToArray();
                    
                    response = await Service.GetRequest(
                        request.Endpoint, 
                        queryParamsArray);
                }

                try
                {
                    bool isSuccess = response.responseCode >= 200 && response.responseCode < 300;
                    bool canNeverWork = response.responseCode >= 300 && response.responseCode < 500;
                    bool isServerError = response.responseCode >= 500 && response.responseCode < 600;

                    // If successful
                    if (isSuccess)
                    {
                        File.Delete(filePath);
                        ForgetRetryState(guid);
                        Log($"Successfully processed queued request: {filePath}", LogLevel.Verbose);
                    }
                    else if (canNeverWork)
                    {
                        // If it can never work, delete the file to prevent retrying
                        File.Delete(filePath);
                        ForgetRetryState(guid);

                        _lastError = $"Request to {request.Endpoint} failed with response code {response.responseCode}. The request will be discarded.";

                        Debug.LogError(
                            $"Request to {request.Endpoint} failed with response code {response.responseCode}. The request will be discarded.");
                    }
                    else if (isServerError)
                    {
                        _serverErrorCounts.TryGetValue(guid, out var serverErrors);
                        serverErrors++;
                        _serverErrorCounts[guid] = serverErrors;

                        if (serverErrors >= MaxServerErrorAttempts)
                        {
                            // Keep the data, but stop retrying it so it cannot
                            // starve the queue. Retried on the next app launch.
                            var failedFolder = Path.Combine(FolderPath, FailedFolderName);
                            Directory.CreateDirectory(failedFolder);
                            File.Move(filePath, Path.Combine(failedFolder, Path.GetFileName(filePath)));
                            ForgetRetryState(guid);

                            _lastError = $"Request to {request.Endpoint} failed with response code {response.responseCode} {serverErrors} times. The request was parked and will be retried on the next app launch.";

                            Debug.LogWarning(_lastError);
                        }
                        else
                        {
                            ScheduleRetry(guid);

                            _lastError = $"Request to {request.Endpoint} failed with response code {response.responseCode}. The request will be retried with a delay.";

                            Debug.LogWarning(_lastError);
                        }
                    }
                    else
                    {
                        // Every other response code (like 0 for network error) is retried with a delay,
                        // but is never parked: the data is fine, the device is probably offline
                        ScheduleRetry(guid);
                    }
                    Log($"Finished processing queued request: {filePath}. Success: {isSuccess}, CanNeverWork: {canNeverWork}", LogLevel.Verbose);
                }
                finally
                {
                    response.Dispose();
                }
            }
            catch (Exception ex)
            {
                Debug.LogError($"Error processing network queue file {filePath}: {ex.Message}");
                Debug.LogException(ex);
                _onException?.Invoke(ex);
                ScheduleRetry(guid);
            }
            finally
            {
                // Remove endpoint from currently processing list
                if (endpoint != null)
                {
                    _currentlyProcessingEndpoints.Remove(endpoint);
                }
                
                // Remove this GUID from busy list
                _busyGuids.Remove(guid);
            }
        }
    }

    [Serializable]
    internal class SerializedRequest
    {
        public string Endpoint { get; set; }
        public object Body { get; set; }
        public List<KeyValuePair<string, string>> QueryParameters { get; set; } = new();
    }
}