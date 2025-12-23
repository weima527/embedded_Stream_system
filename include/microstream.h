/**
 * @file microstream.h
 * @brief MicroStream Engine - Zero-copy, Flash-native embedded stream processing
 *
 * This header provides the C API for MicroStream Engine, designed for
 * RTOS environments with limited resources.
 *
 * ## Features
 * - Zero-copy processing with FlatBuffers
 * - At-least-once delivery semantics
 * - Flash-native WAL and state storage
 * - Sliding/Tumbling windows
 * - Hash Join with Flash-backed lookup tables
 *
 * ## Quick Start
 * ```c
 * #include "microstream.h"
 *
 * // Initialize engine
 * mse_init_default();
 *
 * // Create pipeline
 * mse_pipeline_t* p = mse_pipeline_create(1);
 * mse_pipeline_add_source(p, "traffic");
 * mse_pipeline_add_window(p, MSE_WINDOW_SLIDING, 30000, 10000);
 * mse_pipeline_add_sink(p, my_callback, NULL);
 * mse_pipeline_start(p);
 *
 * // Process data
 * mse_ingest(p, data, len, timestamp);
 * mse_process(p, NULL);
 * ```
 */

#ifndef MICROSTREAM_H
#define MICROSTREAM_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ============================================================================
 * Version
 * ============================================================================ */

#define MSE_VERSION_MAJOR 0
#define MSE_VERSION_MINOR 1
#define MSE_VERSION_PATCH 0

/* ============================================================================
 * Error Codes
 * ============================================================================ */

/** Error type */
typedef int32_t mse_err_t;

/** Success */
#define MSE_OK                  0

/** Generic error */
#define MSE_ERROR               (-1)

/** Invalid parameter */
#define MSE_INVALID_PARAM       (-2)

/** Out of memory */
#define MSE_OUT_OF_MEMORY       (-3)

/** Not initialized */
#define MSE_NOT_INITIALIZED     (-4)

/** Buffer full */
#define MSE_BUFFER_FULL         (-5)

/** Flash error */
#define MSE_FLASH_ERROR         (-6)

/** WAL corrupted */
#define MSE_WAL_CORRUPTED       (-200)

/** Key not found */
#define MSE_KEY_NOT_FOUND       (-300)

/** Pipeline not running */
#define MSE_PIPELINE_NOT_RUNNING (-503)

/* ============================================================================
 * Types
 * ============================================================================ */

/** Opaque engine handle */
typedef struct mse_engine mse_engine_t;

/** Opaque pipeline handle */
typedef struct mse_pipeline mse_pipeline_t;

/** Window type */
typedef enum {
    MSE_WINDOW_TUMBLING = 0,    /**< Non-overlapping window */
    MSE_WINDOW_SLIDING = 1,     /**< Overlapping window */
    MSE_WINDOW_SESSION = 2      /**< Gap-based window */
} mse_window_type_t;

/** Join type */
typedef enum {
    MSE_JOIN_LOOKUP = 0,        /**< Lookup join against table */
    MSE_JOIN_INNER = 1,         /**< Inner stream-stream join */
    MSE_JOIN_LEFT_OUTER = 2     /**< Left outer join */
} mse_join_type_t;

/** Sink callback function type */
typedef int (*mse_sink_callback_t)(
    uint64_t event_id,
    uint64_t timestamp,
    const uint8_t* key,
    size_t key_len,
    const uint8_t* value,
    size_t value_len,
    void* user_data
);

/** Filter callback function type (return non-zero to pass) */
typedef int (*mse_filter_callback_t)(
    const uint8_t* key,
    size_t key_len,
    const uint8_t* value,
    size_t value_len,
    void* user_data
);

/** Engine configuration */
typedef struct {
    const char* wal_partition;      /**< WAL partition path */
    const char* state_partition;    /**< State partition path */
    uint32_t wal_segment_size;      /**< WAL segment size (default: 4096) */
    uint32_t wal_segment_count;     /**< Number of WAL segments (default: 256) */
    uint32_t memtable_capacity;     /**< MemTable capacity (default: 64) */
    uint32_t ring_buffer_capacity;  /**< Ring buffer capacity (default: 256) */
} mse_config_t;

/** Pipeline configuration */
typedef struct {
    uint16_t id;                    /**< Pipeline ID */
    uint16_t batch_size;            /**< Batch processing size (default: 16) */
    uint32_t timeout_ms;            /**< Processing timeout (default: 1000) */
    uint32_t checkpoint_interval_ms;/**< Checkpoint interval (default: 5000) */
} mse_pipeline_config_t;

/** Event structure */
typedef struct {
    uint64_t event_id;              /**< Event identifier */
    uint64_t timestamp;             /**< Event timestamp (ms) */
    const uint8_t* key;             /**< Event key */
    size_t key_len;                 /**< Key length */
    const uint8_t* value;           /**< Event value */
    size_t value_len;               /**< Value length */
} mse_event_t;

/** Statistics */
typedef struct {
    uint64_t events_processed;      /**< Total events processed */
    uint64_t events_filtered;       /**< Total events filtered */
    uint64_t wal_write_offset;      /**< WAL write offset */
    uint64_t wal_commit_offset;     /**< WAL commit offset */
    uint64_t watermark;             /**< Current watermark */
    uint32_t memory_used;           /**< Memory used (bytes) */
    uint32_t flash_used;            /**< Flash used (bytes) */
} mse_stats_t;

/* ============================================================================
 * Engine API
 * ============================================================================ */

/**
 * @brief Get library version string.
 * @return Version string (e.g., "0.1.0")
 */
const char* mse_version(void);

/**
 * @brief Initialize engine with default configuration.
 * @return MSE_OK on success
 */
mse_err_t mse_init_default(void);

/**
 * @brief Initialize engine with custom configuration.
 * @param config Engine configuration
 * @return MSE_OK on success
 */
mse_err_t mse_init(const mse_config_t* config);

/**
 * @brief Shutdown the engine and release resources.
 * @return MSE_OK on success
 */
mse_err_t mse_shutdown(void);

/* ============================================================================
 * Pipeline API
 * ============================================================================ */

/**
 * @brief Create a new pipeline.
 * @param id Pipeline identifier
 * @return Pipeline handle or NULL on error
 */
mse_pipeline_t* mse_pipeline_create(uint16_t id);

/**
 * @brief Create a pipeline with configuration.
 * @param config Pipeline configuration
 * @return Pipeline handle or NULL on error
 */
mse_pipeline_t* mse_pipeline_create_with_config(const mse_pipeline_config_t* config);

/**
 * @brief Destroy a pipeline and release resources.
 * @param pipeline Pipeline handle
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_destroy(mse_pipeline_t* pipeline);

/**
 * @brief Add a source operator.
 * @param pipeline Pipeline handle
 * @param name Source name
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_add_source(mse_pipeline_t* pipeline, const char* name);

/**
 * @brief Add a sink operator.
 * @param pipeline Pipeline handle
 * @param callback Callback for each output record
 * @param user_data User data passed to callback
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_add_sink(
    mse_pipeline_t* pipeline,
    mse_sink_callback_t callback,
    void* user_data
);

/**
 * @brief Add a filter operator.
 * @param pipeline Pipeline handle
 * @param callback Filter predicate (return non-zero to pass)
 * @param user_data User data passed to callback
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_add_filter(
    mse_pipeline_t* pipeline,
    mse_filter_callback_t callback,
    void* user_data
);

/**
 * @brief Add a window operator.
 * @param pipeline Pipeline handle
 * @param window_type Type of window
 * @param size_ms Window size in milliseconds
 * @param slide_ms Slide interval (for sliding windows)
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_add_window(
    mse_pipeline_t* pipeline,
    mse_window_type_t window_type,
    uint64_t size_ms,
    uint64_t slide_ms
);

/**
 * @brief Add a lookup join operator.
 * @param pipeline Pipeline handle
 * @param table_name Name of the lookup table
 * @param key_field Field to use as join key
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_add_join_lookup(
    mse_pipeline_t* pipeline,
    const char* table_name,
    const char* key_field
);

/**
 * @brief Start the pipeline.
 * @param pipeline Pipeline handle
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_start(mse_pipeline_t* pipeline);

/**
 * @brief Stop the pipeline.
 * @param pipeline Pipeline handle
 * @return MSE_OK on success
 */
mse_err_t mse_pipeline_stop(mse_pipeline_t* pipeline);

/* ============================================================================
 * Data Ingestion API
 * ============================================================================ */

/**
 * @brief Ingest raw data into the pipeline.
 *
 * This function is safe to call from interrupt context.
 *
 * @param pipeline Pipeline handle
 * @param data Raw data bytes
 * @param len Data length
 * @param timestamp Event timestamp (ms since epoch or boot)
 * @return MSE_OK on success
 */
mse_err_t mse_ingest(
    mse_pipeline_t* pipeline,
    const uint8_t* data,
    size_t len,
    uint64_t timestamp
);

/**
 * @brief Ingest a structured event.
 * @param pipeline Pipeline handle
 * @param event Event structure
 * @return MSE_OK on success
 */
mse_err_t mse_ingest_event(mse_pipeline_t* pipeline, const mse_event_t* event);

/**
 * @brief Commit processed events up to the given offset.
 *
 * This marks events as successfully processed for at-least-once semantics.
 *
 * @param pipeline Pipeline handle
 * @param offset WAL offset to commit
 * @return MSE_OK on success
 */
mse_err_t mse_commit(mse_pipeline_t* pipeline, uint64_t offset);

/* ============================================================================
 * State Store API
 * ============================================================================ */

/**
 * @brief Put a key-value pair in the state store.
 * @param key Key bytes
 * @param key_len Key length
 * @param value Value bytes
 * @param value_len Value length
 * @return MSE_OK on success
 */
mse_err_t mse_state_put(
    const uint8_t* key,
    size_t key_len,
    const uint8_t* value,
    size_t value_len
);

/**
 * @brief Get a value from the state store.
 * @param key Key bytes
 * @param key_len Key length
 * @param value_out Output buffer for value
 * @param value_capacity Capacity of output buffer
 * @param value_len_out Actual value length
 * @return MSE_OK on success, MSE_KEY_NOT_FOUND if not found
 */
mse_err_t mse_state_get(
    const uint8_t* key,
    size_t key_len,
    uint8_t* value_out,
    size_t value_capacity,
    size_t* value_len_out
);

/**
 * @brief Delete a key from the state store.
 * @param key Key bytes
 * @param key_len Key length
 * @return MSE_OK on success
 */
mse_err_t mse_state_delete(const uint8_t* key, size_t key_len);

/* ============================================================================
 * Lookup Table API
 * ============================================================================ */

/**
 * @brief Update a lookup table entry.
 * @param table_name Name of the lookup table
 * @param key Key bytes
 * @param key_len Key length
 * @param value Value bytes
 * @param value_len Value length
 * @return MSE_OK on success
 */
mse_err_t mse_lookup_table_put(
    const char* table_name,
    const uint8_t* key,
    size_t key_len,
    const uint8_t* value,
    size_t value_len
);

/**
 * @brief Get a value from a lookup table.
 * @param table_name Name of the lookup table
 * @param key Key bytes
 * @param key_len Key length
 * @param value_out Output buffer for value
 * @param value_capacity Capacity of output buffer
 * @param value_len_out Actual value length
 * @return MSE_OK on success, MSE_KEY_NOT_FOUND if not found
 */
mse_err_t mse_lookup_table_get(
    const char* table_name,
    const uint8_t* key,
    size_t key_len,
    uint8_t* value_out,
    size_t value_capacity,
    size_t* value_len_out
);

/* ============================================================================
 * Processing and Monitoring API
 * ============================================================================ */

/**
 * @brief Process pending events.
 *
 * This should be called from the main processing task.
 *
 * @param pipeline Pipeline handle
 * @param processed_out Number of events processed (can be NULL)
 * @return MSE_OK on success
 */
mse_err_t mse_process(mse_pipeline_t* pipeline, uint32_t* processed_out);

/**
 * @brief Advance the watermark.
 *
 * This should be called periodically to trigger time-based operations.
 *
 * @param pipeline Pipeline handle
 * @param new_watermark New watermark timestamp
 * @return MSE_OK on success
 */
mse_err_t mse_advance_watermark(mse_pipeline_t* pipeline, uint64_t new_watermark);

/**
 * @brief Trigger a checkpoint.
 * @param pipeline Pipeline handle
 * @return MSE_OK on success
 */
mse_err_t mse_checkpoint(mse_pipeline_t* pipeline);

/**
 * @brief Get engine statistics.
 * @param stats Output statistics structure
 * @return MSE_OK on success
 */
mse_err_t mse_get_stats(mse_stats_t* stats);

#ifdef __cplusplus
}
#endif

#endif /* MICROSTREAM_H */
