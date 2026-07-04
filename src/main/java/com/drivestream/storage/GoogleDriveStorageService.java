package com.drivestream.storage;

import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.client.http.ByteArrayContent;
import com.google.api.services.drive.Drive;
import com.google.api.services.drive.model.File;
import com.google.api.services.drive.model.FileList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

/**
 * Low-level storage adapter for Google Drive operations.
 * Provides CRUD methods for folders and files used by the higher-level
 * topic, partition, and offset managers.
 */
public class GoogleDriveStorageService {

    private static final Logger log = LoggerFactory.getLogger(GoogleDriveStorageService.class);
    private static final String FOLDER_MIME = "application/vnd.google-apps.folder";
    private static final String TEXT_MIME = "text/plain";

    private final Drive drive;

    public GoogleDriveStorageService(Drive drive) {
        this.drive = drive;
    }

    // ── Folder Operations ────────────────────────────────────────

    /**
     * Creates a folder inside the given parent folder on Google Drive.
     *
     * @param name     the folder name
     * @param parentId the parent folder's Drive ID
     * @return the newly created folder's Drive ID
     */
    public String createFolder(String name, String parentId) throws IOException {
        File folderMetadata = new File();
        folderMetadata.setName(name);
        folderMetadata.setMimeType(FOLDER_MIME);
        folderMetadata.setParents(Collections.singletonList(parentId));

        File folder = drive.files().create(folderMetadata)
                .setFields("id, name")
                .execute();

        log.info("Created folder '{}' (id: {}) in parent {}", name, folder.getId(), parentId);
        return folder.getId();
    }

    // ── File Operations ──────────────────────────────────────────

    /**
     * Creates a new text file with the given content inside a parent folder.
     *
     * @param name     the file name (e.g., "partition-0.json")
     * @param parentId the parent folder's Drive ID
     * @param content  the initial file content
     * @return the newly created file's Drive ID
     */
    public String createFile(String name, String parentId, String content) throws IOException {
        File fileMetadata = new File();
        fileMetadata.setName(name);
        fileMetadata.setParents(Collections.singletonList(parentId));

        ByteArrayContent mediaContent = new ByteArrayContent(TEXT_MIME,
                content.getBytes(StandardCharsets.UTF_8));

        File file = drive.files().create(fileMetadata, mediaContent)
                .setFields("id, name")
                .execute();

        log.info("Created file '{}' (id: {}) in parent {}", name, file.getId(), parentId);
        return file.getId();
    }

    /**
     * Reads the full text content of a file from Google Drive.
     * Handles empty files gracefully (Google Drive returns 416 for 0-byte downloads).
     *
     * @param fileId the Drive file ID
     * @return the file content as a UTF-8 string, or empty string if file is empty
     */
    public String readFile(String fileId) throws IOException {
        // First check file size — Drive returns 416 for 0-byte file downloads
        File fileMeta = drive.files().get(fileId)
                .setFields("id, name, size")
                .execute();

        Long size = fileMeta.getSize();
        if (size == null || size == 0) {
            log.debug("File {} is empty (size={})", fileId, size);
            return "";
        }

        try {
            ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            drive.files().get(fileId).executeMediaAndDownloadTo(outputStream);
            String content = outputStream.toString(StandardCharsets.UTF_8);
            log.debug("Read {} bytes from file {}", content.length(), fileId);
            return content;
        } catch (GoogleJsonResponseException e) {
            if (e.getStatusCode() == 416) {
                // 416 = Requested Range Not Satisfiable → file is empty
                log.debug("File {} returned 416 (empty), returning empty string", fileId);
                return "";
            }
            throw e;
        }
    }

    /**
     * Overwrites the entire content of a file on Google Drive.
     * Used for updating metadata and offset files.
     *
     * @param fileId  the Drive file ID
     * @param content the new file content
     */
    public void updateFile(String fileId, String content) throws IOException {
        ByteArrayContent mediaContent = new ByteArrayContent(TEXT_MIME,
                content.getBytes(StandardCharsets.UTF_8));

        drive.files().update(fileId, null, mediaContent).execute();
        log.debug("Updated file {} ({} bytes)", fileId, content.length());
    }

    /**
     * Appends content to an existing file by reading its current content,
     * concatenating the new content, and writing it back.
     *
     * Note: This is a read-modify-write operation. For high concurrency
     * scenarios, external locking would be needed.
     *
     * @param fileId  the Drive file ID
     * @param content the content to append
     */
    public void appendToFile(String fileId, String content) throws IOException {
        String existing = readFile(fileId);

        String updated;
        if (existing.isEmpty()) {
            updated = content;
        } else if (existing.endsWith("\n")) {
            updated = existing + content;
        } else {
            updated = existing + "\n" + content;
        }

        updateFile(fileId, updated);
        log.debug("Appended {} bytes to file {}", content.length(), fileId);
    }

    // ── Search Operations ────────────────────────────────────────

    /**
     * Finds a file or folder by name within a parent folder.
     *
     * @param name     the file/folder name to search for
     * @param parentId the parent folder's Drive ID
     * @return the Drive file ID, or null if not found
     */
    public String findFileByName(String name, String parentId) throws IOException {
        String query = String.format(
                "name = '%s' and '%s' in parents and trashed = false",
                escapeDriveQuery(name), parentId);

        FileList result = drive.files().list()
                .setQ(query)
                .setFields("files(id, name)")
                .setPageSize(1)
                .execute();

        List<File> files = result.getFiles();
        if (files == null || files.isEmpty()) {
            log.debug("File '{}' not found in parent {}", name, parentId);
            return null;
        }

        String fileId = files.getFirst().getId();
        log.debug("Found file '{}' (id: {}) in parent {}", name, fileId, parentId);
        return fileId;
    }

    /**
     * Lists all files (non-folders) within a folder.
     *
     * @param folderId the folder's Drive ID
     * @return list of Drive File objects
     */
    public List<File> listFilesInFolder(String folderId) throws IOException {
        String query = String.format(
                "'%s' in parents and trashed = false and mimeType != '%s'",
                folderId, FOLDER_MIME);

        FileList result = drive.files().list()
                .setQ(query)
                .setFields("files(id, name, mimeType, size)")
                .setPageSize(100)
                .execute();

        List<File> files = result.getFiles();
        log.debug("Listed {} files in folder {}", files != null ? files.size() : 0, folderId);
        return files != null ? files : Collections.emptyList();
    }

    /**
     * Lists all folders within a parent folder.
     *
     * @param parentId the parent folder's Drive ID
     * @return list of Drive File objects representing sub-folders
     */
    public List<File> listFoldersInFolder(String parentId) throws IOException {
        String query = String.format(
                "'%s' in parents and trashed = false and mimeType = '%s'",
                parentId, FOLDER_MIME);

        FileList result = drive.files().list()
                .setQ(query)
                .setFields("files(id, name)")
                .setPageSize(100)
                .execute();

        List<File> files = result.getFiles();
        return files != null ? files : Collections.emptyList();
    }

    /**
     * Deletes a file or folder (and all its children) from Drive.
     *
     * @param fileId the Drive file/folder ID to delete
     */
    public void deleteFile(String fileId) throws IOException {
        drive.files().delete(fileId).execute();
        log.info("Deleted file/folder {}", fileId);
    }

    // ── Helpers ──────────────────────────────────────────────────

    /**
     * Escapes single quotes in Drive API query strings.
     */
    private String escapeDriveQuery(String value) {
        return value.replace("'", "\\'");
    }
}
