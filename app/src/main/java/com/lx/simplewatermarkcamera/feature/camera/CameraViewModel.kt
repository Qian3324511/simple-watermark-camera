package com.lx.simplewatermarkcamera.feature.camera

import android.app.Application
import android.net.Uri
import androidx.camera.core.ImageCapture
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import com.lx.simplewatermarkcamera.core.OperationResult
import com.lx.simplewatermarkcamera.core.runOperation
import com.lx.simplewatermarkcamera.data.LocationRepository
import com.lx.simplewatermarkcamera.data.LogoStore
import com.lx.simplewatermarkcamera.data.PhotoStorageRepository
import com.lx.simplewatermarkcamera.data.SavedPhotoResult
import com.lx.simplewatermarkcamera.data.SettingsRepository
import com.lx.simplewatermarkcamera.data.WatermarkRenderer
import com.lx.simplewatermarkcamera.data.WeatherRepository
import com.lx.simplewatermarkcamera.domain.CaptureMetadata
import com.lx.simplewatermarkcamera.domain.HeadingSnapshot
import com.lx.simplewatermarkcamera.domain.PhotoFileNameGenerator
import com.lx.simplewatermarkcamera.domain.WatermarkConfig
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.File
import java.time.Instant

data class CameraUiState(
    val config: WatermarkConfig = WatermarkConfig.Default,
    val latestHeading: HeadingSnapshot? = null,
    val flashMode: Int = ImageCapture.FLASH_MODE_AUTO,
    val isCapturing: Boolean = false,
    val status: String = "",
    val lastResult: SavedPhotoResult? = null,
)

class CameraViewModel(application: Application) : AndroidViewModel(application) {
    private val settingsRepository = SettingsRepository(application)
    private val storageRepository = PhotoStorageRepository(application)
    private val locationRepository = LocationRepository(application)
    private val weatherRepository = WeatherRepository()
    private val renderer = WatermarkRenderer(application)
    private val mutable = MutableStateFlow(CameraUiState())

    init {
        viewModelScope.launch(Dispatchers.IO) {
            runCatching { storageRepository.cleanupOldTempFiles() }
        }
    }

    val uiState: StateFlow<CameraUiState> = combine(
        settingsRepository.configFlow,
        mutable,
    ) { config, state -> state.copy(config = config) }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), CameraUiState())

    fun createTempCaptureFile(): File = storageRepository.createTempCaptureFile()

    fun updateHeading(heading: HeadingSnapshot) {
        mutable.update { it.copy(latestHeading = heading) }
    }

    fun setCapturing(isCapturing: Boolean) {
        mutable.update { it.copy(isCapturing = isCapturing) }
    }

    fun cycleFlash() {
        mutable.update {
            val next = when (it.flashMode) {
                ImageCapture.FLASH_MODE_AUTO -> ImageCapture.FLASH_MODE_ON
                ImageCapture.FLASH_MODE_ON -> ImageCapture.FLASH_MODE_OFF
                else -> ImageCapture.FLASH_MODE_AUTO
            }
            it.copy(flashMode = next)
        }
    }

    fun onCaptureError(message: String) {
        mutable.update { it.copy(isCapturing = false, status = message) }
    }

    fun clearStatus() {
        mutable.update { it.copy(status = "") }
    }

    fun updateConfig(transform: (WatermarkConfig) -> WatermarkConfig) {
        viewModelScope.launch { settingsRepository.update(transform) }
    }

    fun saveLogo(uri: Uri) {
        viewModelScope.launch(Dispatchers.IO) {
            val result = runOperation("Logo 保存失败") { LogoStore.copyToPrivateStorage(getApplication(), uri) }
            when (result) {
                is OperationResult.Success ->
                    settingsRepository.update { it.copy(logoPath = result.value, showLogo = true) }
                is OperationResult.Failure ->
                    mutable.update { it.copy(status = result.message) }
            }
        }
    }

    fun processCapturedFile(source: File) {
        viewModelScope.launch {
            mutable.update { it.copy(isCapturing = true, status = "正在生成水印…") }
            // 拍照瞬间快照，避免 config 和 heading 来自不同时间点
            val snapshot = uiState.value
            val config = snapshot.config
            val heading = snapshot.latestHeading
            val now = Instant.now()
            val inserted = mutableListOf<Uri>()
            val result = withContext(Dispatchers.IO) {
                runOperation("照片处理失败") {
                    val location = if (config.needsLocation) {
                        locationRepository.currentOrLastKnownLocation(resolveAddress = config.showAddress)
                    } else null
                    val weather = if (config.showWeather) weatherRepository.currentWeather(location) else null
                    val metadata = CaptureMetadata(
                        capturedAt = now,
                        location = location,
                        weather = weather,
                        heading = heading,
                    )
                    val watermarkedBytes = renderer.renderJpeg(source, config, metadata)
                    val locationForExif = if (config.writeGpsExif) location else null
                    val watermarkedUri = storageRepository.saveJpeg(
                        bytes = watermarkedBytes,
                        fileName = PhotoFileNameGenerator.generate(now, "WM"),
                        subFolder = "Watermarked",
                        locationForExif = locationForExif,
                    )
                    inserted += watermarkedUri
                    val originalUri = if (config.saveOriginal) {
                        val original = storageRepository.saveJpeg(
                            bytes = source.readBytes(),
                            fileName = PhotoFileNameGenerator.generate(now, "ORIGINAL"),
                            subFolder = "Original",
                        )
                        inserted += original
                        original
                    } else null
                    source.delete()
                    SavedPhotoResult(watermarkedUri, originalUri)
                }
            }
            when (result) {
                is OperationResult.Success -> {
                    val originalText = if (result.value.originalUri != null) "，原图已保存" else ""
                    mutable.update {
                        it.copy(
                            isCapturing = false,
                            status = "水印照片已保存$originalText",
                            lastResult = result.value,
                        )
                    }
                }
                is OperationResult.Failure -> {
                    source.delete()
                    inserted.forEach { storageRepository.delete(it) }
                    mutable.update { it.copy(isCapturing = false, status = result.message) }
                }
            }
        }
    }

    /**
     * 从相册导入照片（全景图等系统相机拍的图）并加水印。
     * 导入瞬间取当前定位与方位，水印内容与拍照流程一致。
     */
    fun importAndWatermark(uri: Uri) {
        viewModelScope.launch {
            mutable.update { it.copy(isCapturing = true, status = "正在导入处理…") }
            val result = withContext(Dispatchers.IO) {
                runOperation("导入处理失败") {
                    val source = copyUriToTempFile(uri)
                    try {
                        val config = uiState.value.config
                        val location = if (config.needsLocation) {
                            locationRepository.currentOrLastKnownLocation(resolveAddress = config.showAddress)
                        } else null
                        val metadata = CaptureMetadata(
                            capturedAt = Instant.now(),
                            location = location,
                            heading = uiState.value.latestHeading,
                        )
                        val watermarkedBytes = renderer.renderJpeg(source, config, metadata)
                        val watermarkedUri = storageRepository.saveJpeg(
                            bytes = watermarkedBytes,
                            fileName = PhotoFileNameGenerator.generate(Instant.now(), "WM"),
                            subFolder = "Watermarked",
                            locationForExif = if (config.writeGpsExif) location else null,
                        )
                        SavedPhotoResult(watermarkedUri, null)
                    } finally {
                        source.delete()
                    }
                }
            }
            when (result) {
                is OperationResult.Success -> {
                    mutable.update {
                        it.copy(isCapturing = false, status = "水印照片已保存", lastResult = result.value)
                    }
                }
                is OperationResult.Failure -> {
                    mutable.update { it.copy(isCapturing = false, status = result.message) }
                }
            }
        }
    }

    private fun copyUriToTempFile(uri: Uri): File {
        val dir = File(getApplication<Application>().cacheDir, "imports").apply { mkdirs() }
        val file = File(dir, PhotoFileNameGenerator.generate(Instant.now(), "IMPORT"))
        getApplication<Application>().contentResolver.openInputStream(uri)?.use { input ->
            file.outputStream().use { output -> input.copyTo(output) }
        } ?: error("无法读取所选照片")
        return file
    }
}
