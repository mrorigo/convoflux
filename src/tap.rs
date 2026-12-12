use anyhow::{bail, Result};
use objc2::rc::Retained;
use objc2::{msg_send, AnyThread};
use objc2_core_audio::{
    kAudioDevicePropertyDeviceUID, kAudioDevicePropertyNominalSampleRate,
    kAudioHardwarePropertyDefaultOutputDevice, kAudioObjectPropertyElementMain,
    kAudioObjectPropertyScopeGlobal, kAudioObjectSystemObject, AudioDeviceCreateIOProcID,
    AudioDeviceDestroyIOProcID, AudioDeviceIOProc, AudioDeviceIOProcID, AudioDeviceStart,
    AudioDeviceStop, AudioHardwareCreateAggregateDevice, AudioHardwareCreateProcessTap,
    AudioHardwareDestroyAggregateDevice, AudioHardwareDestroyProcessTap,
    AudioObjectGetPropertyData, AudioObjectID, AudioObjectPropertyAddress, CATapDescription,
    CATapMuteBehavior,
};
use objc2_core_audio_types::{AudioBufferList, AudioTimeStamp};
use objc2_core_foundation::{CFDictionary, CFString};
use objc2_foundation::{NSArray, NSDictionary, NSNumber, NSString, NSUUID};
use rtrb::Producer;
use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

// Core Audio Aggregate Device dictionary keys (AudioHardware.h)
const AGGREGATE_NAME_KEY: &str = "name";
const AGGREGATE_UID_KEY: &str = "uid";
const AGGREGATE_MAIN_SUBDEVICE_KEY: &str = "subdevices";
const AGGREGATE_TAP_LIST_KEY: &str = "taps";
const AGGREGATE_IS_PRIVATE_KEY: &str = "private";
const AGGREGATE_TAP_AUTO_START_KEY: &str = "tapautostart";

trait CoreAudioBackend: Send + Sync {
    fn create_tap(&self, description: &CATapDescription) -> Result<AudioObjectID>;
    fn default_output_device(&self) -> Result<AudioObjectID>;
    fn device_uid(&self, device_id: AudioObjectID) -> Result<Retained<NSString>>;
    fn device_sample_rate(&self, device_id: AudioObjectID) -> Result<f64>;
    fn create_aggregate(&self, description: &CFDictionary) -> Result<AudioObjectID>;
    fn create_io_proc(
        &self,
        aggregate_id: AudioObjectID,
        callback: AudioDeviceIOProc,
        client_data: *mut c_void,
    ) -> Result<AudioDeviceIOProcID>;
    fn start_io(&self, aggregate_id: AudioObjectID, io_proc_id: AudioDeviceIOProcID) -> i32;
    fn stop_io(&self, aggregate_id: AudioObjectID, io_proc_id: AudioDeviceIOProcID) -> i32;
    fn destroy_io_proc(&self, aggregate_id: AudioObjectID, io_proc_id: AudioDeviceIOProcID) -> i32;
    fn destroy_aggregate(&self, aggregate_id: AudioObjectID) -> i32;
    fn destroy_tap(&self, tap_id: AudioObjectID) -> i32;
}

struct NativeCoreAudioBackend;

struct TapCallbackState {
    producer: Producer<f32>,
    dropped_samples: Arc<AtomicU64>,
}

/// Real-time Core Audio HAL callback.
///
/// INVARIANT: Must never allocate, acquire locks, perform disk/network I/O, or panic.
/// Deadline is ~10.67 ms for 512 frames @ 48 kHz; missing deadlines causes `coreaudiod`
/// to silently zero-fill buffers.
unsafe extern "C-unwind" fn tap_io_proc(
    _in_device: AudioObjectID,
    _in_now: NonNull<AudioTimeStamp>,
    in_input_data: NonNull<AudioBufferList>,
    _in_input_time: NonNull<AudioTimeStamp>,
    _out_output_data: NonNull<AudioBufferList>,
    _in_output_time: NonNull<AudioTimeStamp>,
    in_client_data: *mut c_void,
) -> i32 {
    if in_client_data.is_null() {
        return 0;
    }
    // SAFETY: `SystemAudioTap` keeps this allocation alive until after Core Audio stops and
    // destroys the IOProc. Core Audio invokes this callback serially for that IOProc, and no
    // other thread accesses the producer. The HAL guarantees both non-null references are valid.
    let state = &mut *(in_client_data as *mut TapCallbackState);
    let abl = in_input_data.as_ref();

    let num_buffers = abl.mNumberBuffers as usize;
    if num_buffers == 0 {
        return 0;
    }
    // SAFETY: Core Audio's variable-size AudioBufferList contains `mNumberBuffers` entries.
    let buffers = std::slice::from_raw_parts(abl.mBuffers.as_ptr(), num_buffers);
    for buf in buffers {
        if buf.mData.is_null() || buf.mDataByteSize == 0 {
            continue;
        }
        let byte_count = buf.mDataByteSize as usize;
        if !byte_count.is_multiple_of(std::mem::size_of::<f32>()) {
            continue;
        }
        let float_count = byte_count / std::mem::size_of::<f32>();
        if !(buf.mData as usize).is_multiple_of(std::mem::align_of::<f32>()) {
            continue;
        }
        // SAFETY: The HAL supplies `mDataByteSize` readable bytes. Size divisibility and
        // alignment were checked above, so this is a valid initialized f32 slice.
        let samples = std::slice::from_raw_parts(buf.mData as *const f32, float_count);
        let (_, remainder) = state.producer.push_partial_slice(samples);
        if !remainder.is_empty() {
            state
                .dropped_samples
                .fetch_add(remainder.len() as u64, Ordering::Relaxed);
        }
    }
    0
}

/// Owns a Core Audio process tap and its private aggregate device.
///
/// The object keeps the callback state alive for the lifetime of the running IOProc and tears
/// down Core Audio resources in reverse creation order when dropped. `start` requires macOS
/// process-tap support and the system-audio recording permission.
pub struct SystemAudioTap {
    tap_id: AudioObjectID,
    aggregate_id: AudioObjectID,
    io_proc_id: AudioDeviceIOProcID,
    callback_state: *mut TapCallbackState,
    /// Native rate of the tapped output device, in samples per second.
    pub sample_rate: f64,
    /// Count of samples the real-time ring buffer could not accept.
    pub dropped_samples: Arc<AtomicU64>,
    backend: Arc<dyn CoreAudioBackend>,
}

struct TapResources {
    backend: Arc<dyn CoreAudioBackend>,
    tap_id: Option<AudioObjectID>,
    aggregate_id: Option<AudioObjectID>,
    io_proc_id: Option<AudioDeviceIOProcID>,
    callback_state: *mut TapCallbackState,
    started: bool,
}

impl Drop for TapResources {
    fn drop(&mut self) {
        cleanup_tap_resources(
            &*self.backend,
            self.started,
            self.aggregate_id,
            self.io_proc_id,
            self.tap_id,
            self.callback_state,
        );
    }
}

impl SystemAudioTap {
    /// Creates and starts an unmuted global Core Audio Process Tap that writes into `producer`.
    ///
    /// The process tap is attached to a private aggregate device so system output can be
    /// captured before Bluetooth encoding. This requires macOS 14.2 or newer and the user's
    /// Screen & System Audio Recording permission. The producer must be paired with a live
    /// consumer that can keep up with the output stream; overflow is counted in
    /// [`Self::dropped_samples`].
    ///
    /// # Arguments
    /// * `producer` - Lock-free ring-buffer producer used by the real-time HAL callback.
    ///
    /// # Returns
    /// A started tap and its observed output-device sample rate.
    ///
    /// # Errors
    /// Returns an error when Core Audio cannot query the output device or create/start any tap
    /// resource. Resources created before an error are released by an RAII cleanup guard.
    pub fn start(producer: Producer<f32>) -> Result<Self> {
        Self::start_with_backend(producer, Arc::new(NativeCoreAudioBackend))
    }

    fn start_with_backend(
        producer: Producer<f32>,
        backend: Arc<dyn CoreAudioBackend>,
    ) -> Result<Self> {
        // SAFETY: Objective-C objects are retained for all messages and Core Audio output
        // pointers refer to initialized local storage. `TapResources` owns each successful
        // HAL allocation until it is transferred to `SystemAudioTap` or cleaned on error.
        unsafe {
            tracing::debug!("Creating Core Audio tap description");
            let empty_excludes = NSArray::<NSNumber>::new();
            let tap_desc: Retained<CATapDescription> = msg_send![
                CATapDescription::alloc(),
                initStereoGlobalTapButExcludeProcesses: &*empty_excludes
            ];
            let tap_uuid = NSUUID::new();
            tap_desc.setUUID(&tap_uuid);
            tap_desc.setMuteBehavior(CATapMuteBehavior::Unmuted);

            let tap_id = backend.create_tap(&tap_desc)?;
            let mut resources = TapResources {
                backend: Arc::clone(&backend),
                tap_id: Some(tap_id),
                aggregate_id: None,
                io_proc_id: None,
                callback_state: ptr::null_mut(),
                started: false,
            };
            tracing::debug!(tap_id, "Core Audio process tap created");

            tracing::debug!("Querying default output device");
            let default_out_id = backend.default_output_device()?;
            tracing::debug!(
                device_id = default_out_id,
                "Querying output device UID and sample rate"
            );
            let output_uid = backend.device_uid(default_out_id)?;
            let sample_rate = backend.device_sample_rate(default_out_id)?;
            tracing::debug!(sample_rate, "Output device UID and sample rate obtained");

            let tap_uuid_str = tap_uuid.UUIDString();
            let tap_list = NSArray::from_retained_slice(&[tap_uuid_str]);
            let agg_uid = NSUUID::new().UUIDString();
            let agg_name = NSString::from_str("bt-whistle-private-tap");

            let keys = [
                NSString::from_str(AGGREGATE_NAME_KEY),
                NSString::from_str(AGGREGATE_UID_KEY),
                NSString::from_str(AGGREGATE_MAIN_SUBDEVICE_KEY),
                NSString::from_str(AGGREGATE_TAP_LIST_KEY),
                NSString::from_str(AGGREGATE_IS_PRIVATE_KEY),
                NSString::from_str(AGGREGATE_TAP_AUTO_START_KEY),
            ];
            let vals: [Retained<objc2::runtime::AnyObject>; 6] = [
                Retained::cast_unchecked(agg_name),
                Retained::cast_unchecked(agg_uid),
                Retained::cast_unchecked(output_uid),
                Retained::cast_unchecked(tap_list),
                Retained::cast_unchecked(NSNumber::new_bool(true)),
                Retained::cast_unchecked(NSNumber::new_bool(true)),
            ];
            let key_refs: Vec<&NSString> = keys.iter().map(|k| &**k).collect();
            let val_refs: Vec<&objc2::runtime::AnyObject> = vals.iter().map(|v| &**v).collect();
            let dict = NSDictionary::from_slices(&key_refs, &val_refs);
            // SAFETY: `CFDictionary` and `NSDictionary` share the toll-free bridged runtime
            // representation. The retained `dict` outlives the Core Audio creation call.
            let cf_dict: &CFDictionary = std::mem::transmute(&*dict);

            let aggregate_id = backend.create_aggregate(cf_dict)?;
            resources.aggregate_id = Some(aggregate_id);
            tracing::debug!(aggregate_id, "Core Audio aggregate device created");

            let dropped_samples = Arc::new(AtomicU64::new(0));
            let callback_state = Box::into_raw(Box::new(TapCallbackState {
                producer,
                dropped_samples: Arc::clone(&dropped_samples),
            }));
            resources.callback_state = callback_state;

            let io_proc_id = backend.create_io_proc(
                aggregate_id,
                Some(tap_io_proc),
                callback_state as *mut c_void,
            )?;
            resources.io_proc_id = Some(io_proc_id);
            tracing::debug!("Core Audio IO proc created");

            let status = backend.start_io(aggregate_id, io_proc_id);
            if status != 0 {
                bail!("AudioDeviceStart failed with OSStatus {status}");
            }
            resources.started = true;
            tracing::debug!("Core Audio aggregate device started");

            resources.tap_id = None;
            resources.aggregate_id = None;
            resources.io_proc_id = None;
            resources.callback_state = ptr::null_mut();
            Ok(Self {
                tap_id,
                aggregate_id,
                io_proc_id,
                callback_state,
                sample_rate,
                dropped_samples,
                backend,
            })
        }
    }
}

impl Drop for SystemAudioTap {
    fn drop(&mut self) {
        // Core Audio HAL requires strict teardown ordering: Stop -> DestroyIOProc -> DestroyAgg -> DestroyTap
        cleanup_tap_resources(
            &*self.backend,
            true,
            Some(self.aggregate_id),
            Some(self.io_proc_id),
            Some(self.tap_id),
            self.callback_state,
        );
    }
}

/// Reads the current system output device identifier through Core Audio's property API.
fn get_default_output_device() -> Result<AudioObjectID> {
    let addr = AudioObjectPropertyAddress {
        mSelector: kAudioHardwarePropertyDefaultOutputDevice,
        mScope: kAudioObjectPropertyScopeGlobal,
        mElement: kAudioObjectPropertyElementMain,
    };
    let mut device_id: AudioObjectID = 0;
    let mut size = std::mem::size_of::<AudioObjectID>() as u32;
    // SAFETY: The address and size pointers refer to live local values, and the output pointer
    // targets a writable AudioObjectID with the exact size provided to Core Audio.
    let status = unsafe {
        AudioObjectGetPropertyData(
            kAudioObjectSystemObject as u32,
            NonNull::from(&addr),
            0,
            ptr::null(),
            NonNull::from(&mut size),
            NonNull::from(&mut device_id).cast(),
        )
    };
    if status != 0 {
        bail!("Failed to query default output device: OSStatus {status}");
    }
    Ok(device_id)
}

/// Reads an output device UID and adopts Core Audio's returned CFString.
fn get_device_uid(device_id: AudioObjectID) -> Result<Retained<NSString>> {
    let addr = AudioObjectPropertyAddress {
        mSelector: kAudioDevicePropertyDeviceUID,
        mScope: kAudioObjectPropertyScopeGlobal,
        mElement: kAudioObjectPropertyElementMain,
    };
    let mut uid_cf: *const CFString = ptr::null();
    let mut size = std::mem::size_of::<*const CFString>() as u32;
    // SAFETY: The property address and size are valid locals, and `uid_cf` is writable storage
    // large enough for the returned CFString reference.
    let status = unsafe {
        AudioObjectGetPropertyData(
            device_id,
            NonNull::from(&addr),
            0,
            ptr::null(),
            NonNull::from(&mut size),
            NonNull::from(&mut uid_cf).cast(),
        )
    };
    if status != 0 || uid_cf.is_null() {
        bail!("Failed to query output device UID: OSStatus {status}");
    }
    // SAFETY: Core Audio returns a retained CFString for this property. NSString is toll-free
    // bridged with CFString, so `from_raw` transfers that +1 ownership into `Retained`.
    // SAFETY: Core Audio returns a retained CFString for this property. NSString is toll-free
    // bridged with CFString, so `from_raw` transfers that +1 ownership into `Retained`.
    let ns_str: Retained<NSString> = unsafe { Retained::from_raw(uid_cf as *mut NSString) }
        .ok_or_else(|| anyhow::anyhow!("Core Audio returned a null output device UID"))?;
    Ok(ns_str)
}

/// Reads a device's nominal sample rate through Core Audio's property API.
fn get_device_sample_rate(device_id: AudioObjectID) -> Result<f64> {
    let addr = AudioObjectPropertyAddress {
        mSelector: kAudioDevicePropertyNominalSampleRate,
        mScope: kAudioObjectPropertyScopeGlobal,
        mElement: kAudioObjectPropertyElementMain,
    };
    let mut rate: f64 = 48_000.0;
    let mut size = std::mem::size_of::<f64>() as u32;
    // SAFETY: The property address and size are valid locals, and `rate` is writable storage
    // with the exact size supplied to Core Audio.
    let status = unsafe {
        AudioObjectGetPropertyData(
            device_id,
            NonNull::from(&addr),
            0,
            ptr::null(),
            NonNull::from(&mut size),
            NonNull::from(&mut rate).cast(),
        )
    };
    if status != 0 {
        bail!("Failed to query nominal sample rate: OSStatus {status}");
    }
    Ok(rate)
}

impl CoreAudioBackend for NativeCoreAudioBackend {
    fn create_tap(&self, description: &CATapDescription) -> Result<AudioObjectID> {
        let mut tap_id = 0;
        // SAFETY: `description` remains retained for the duration of the call and `tap_id` is
        // writable storage for the returned object ID.
        let status = unsafe { AudioHardwareCreateProcessTap(Some(description), &mut tap_id) };
        if status != 0 {
            bail!("AudioHardwareCreateProcessTap failed with OSStatus {status}");
        }
        Ok(tap_id)
    }

    fn default_output_device(&self) -> Result<AudioObjectID> {
        get_default_output_device()
    }

    fn device_uid(&self, device_id: AudioObjectID) -> Result<Retained<NSString>> {
        get_device_uid(device_id)
    }

    fn device_sample_rate(&self, device_id: AudioObjectID) -> Result<f64> {
        get_device_sample_rate(device_id)
    }

    fn create_aggregate(&self, description: &CFDictionary) -> Result<AudioObjectID> {
        let mut aggregate_id = 0;
        // SAFETY: `description` is a live Core Foundation dictionary and `aggregate_id` is
        // writable output storage for Core Audio.
        let status = unsafe {
            AudioHardwareCreateAggregateDevice(description, NonNull::from(&mut aggregate_id))
        };
        if status != 0 {
            bail!("AudioHardwareCreateAggregateDevice failed with OSStatus {status}");
        }
        Ok(aggregate_id)
    }

    fn create_io_proc(
        &self,
        aggregate_id: AudioObjectID,
        callback: AudioDeviceIOProc,
        client_data: *mut c_void,
    ) -> Result<AudioDeviceIOProcID> {
        let mut io_proc_id = None;
        // SAFETY: The callback obeys the HAL contract, client data stays alive through teardown,
        // and `io_proc_id` is writable output storage.
        let status = unsafe {
            AudioDeviceCreateIOProcID(
                aggregate_id,
                callback,
                client_data,
                NonNull::from(&mut io_proc_id),
            )
        };
        if status != 0 {
            bail!("AudioDeviceCreateIOProcID failed with OSStatus {status}");
        }
        let io_proc_id =
            io_proc_id.ok_or_else(|| anyhow::anyhow!("Core Audio returned a null IOProc ID"))?;
        Ok(Some(io_proc_id))
    }

    fn start_io(&self, aggregate_id: AudioObjectID, io_proc_id: AudioDeviceIOProcID) -> i32 {
        // SAFETY: Both IDs were returned by successful creation calls in this backend.
        unsafe { AudioDeviceStart(aggregate_id, io_proc_id) }
    }

    fn stop_io(&self, aggregate_id: AudioObjectID, io_proc_id: AudioDeviceIOProcID) -> i32 {
        // SAFETY: Both IDs were returned by successful creation calls in this backend.
        unsafe { AudioDeviceStop(aggregate_id, io_proc_id) }
    }

    fn destroy_io_proc(&self, aggregate_id: AudioObjectID, io_proc_id: AudioDeviceIOProcID) -> i32 {
        // SAFETY: Both IDs were returned by successful creation calls in this backend.
        unsafe { AudioDeviceDestroyIOProcID(aggregate_id, io_proc_id) }
    }

    fn destroy_aggregate(&self, aggregate_id: AudioObjectID) -> i32 {
        // SAFETY: The aggregate ID was returned by a successful creation call.
        unsafe { AudioHardwareDestroyAggregateDevice(aggregate_id) }
    }

    fn destroy_tap(&self, tap_id: AudioObjectID) -> i32 {
        // SAFETY: The tap ID was returned by a successful creation call.
        unsafe { AudioHardwareDestroyProcessTap(tap_id) }
    }
}

fn cleanup_tap_resources(
    backend: &dyn CoreAudioBackend,
    started: bool,
    aggregate_id: Option<AudioObjectID>,
    io_proc_id: Option<AudioDeviceIOProcID>,
    tap_id: Option<AudioObjectID>,
    callback_state: *mut TapCallbackState,
) {
    let mut cleanup_succeeded = true;
    if started {
        if let (Some(aggregate_id), Some(io_proc_id)) = (aggregate_id, io_proc_id) {
            cleanup_succeeded &=
                log_cleanup_status("AudioDeviceStop", backend.stop_io(aggregate_id, io_proc_id));
        }
    }
    if let (Some(aggregate_id), Some(io_proc_id)) = (aggregate_id, io_proc_id) {
        cleanup_succeeded &= log_cleanup_status(
            "AudioDeviceDestroyIOProcID",
            backend.destroy_io_proc(aggregate_id, io_proc_id),
        );
    }
    if let Some(aggregate_id) = aggregate_id {
        cleanup_succeeded &= log_cleanup_status(
            "AudioHardwareDestroyAggregateDevice",
            backend.destroy_aggregate(aggregate_id),
        );
    }
    if let Some(tap_id) = tap_id {
        cleanup_succeeded &= log_cleanup_status(
            "AudioHardwareDestroyProcessTap",
            backend.destroy_tap(tap_id),
        );
    }

    if callback_state.is_null() {
        return;
    }
    if cleanup_succeeded {
        // SAFETY: Every existing IOProc, aggregate, and tap was successfully destroyed before
        // reclaiming the callback allocation that HAL could reference.
        unsafe {
            drop(Box::from_raw(callback_state));
        }
    } else {
        tracing::error!("Retaining Core Audio callback state after incomplete teardown");
    }
}

fn log_cleanup_status(operation: &str, status: i32) -> bool {
    if status != 0 {
        tracing::warn!(operation, status, "Core Audio cleanup call failed");
        false
    } else {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MockCoreAudioBackend {
        calls: Mutex<Vec<&'static str>>,
    }

    impl CoreAudioBackend for MockCoreAudioBackend {
        fn create_tap(&self, _: &CATapDescription) -> Result<AudioObjectID> {
            Ok(1)
        }

        fn default_output_device(&self) -> Result<AudioObjectID> {
            Ok(2)
        }

        fn device_uid(&self, _: AudioObjectID) -> Result<Retained<NSString>> {
            anyhow::bail!("not used in cleanup test")
        }

        fn device_sample_rate(&self, _: AudioObjectID) -> Result<f64> {
            Ok(48_000.0)
        }

        fn create_aggregate(&self, _: &CFDictionary) -> Result<AudioObjectID> {
            Ok(3)
        }

        fn create_io_proc(
            &self,
            _: AudioObjectID,
            _: AudioDeviceIOProc,
            _: *mut c_void,
        ) -> Result<AudioDeviceIOProcID> {
            Ok(Some(tap_io_proc))
        }

        fn start_io(&self, _: AudioObjectID, _: AudioDeviceIOProcID) -> i32 {
            0
        }

        fn stop_io(&self, _: AudioObjectID, _: AudioDeviceIOProcID) -> i32 {
            self.calls.lock().unwrap().push("stop");
            0
        }

        fn destroy_io_proc(&self, _: AudioObjectID, _: AudioDeviceIOProcID) -> i32 {
            self.calls.lock().unwrap().push("destroy_io_proc");
            0
        }

        fn destroy_aggregate(&self, _: AudioObjectID) -> i32 {
            self.calls.lock().unwrap().push("destroy_aggregate");
            0
        }

        fn destroy_tap(&self, _: AudioObjectID) -> i32 {
            self.calls.lock().unwrap().push("destroy_tap");
            0
        }
    }

    #[test]
    fn teardown_uses_reverse_creation_order() {
        let backend = MockCoreAudioBackend::default();
        let (producer, _consumer) = rtrb::RingBuffer::new(8);
        let callback_state = Box::into_raw(Box::new(TapCallbackState {
            producer,
            dropped_samples: Arc::new(AtomicU64::new(0)),
        }));

        cleanup_tap_resources(
            &backend,
            true,
            Some(3),
            Some(Some(tap_io_proc)),
            Some(1),
            callback_state,
        );

        assert_eq!(
            *backend.calls.lock().unwrap(),
            [
                "stop",
                "destroy_io_proc",
                "destroy_aggregate",
                "destroy_tap"
            ]
        );
    }
}
