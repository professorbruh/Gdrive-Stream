# DriveStream — Google Cloud Setup Guide

This guide walks you through setting up OAuth 2.0 credentials so that
DriveStream can read and write event data to your Google Drive.

> **Note**: We use OAuth 2.0 user consent (desktop app flow) instead of a
> service account because Google no longer provides storage quota for
> service accounts on personal Google Drive.

---

## Prerequisites

- A Google account (personal Gmail or Google Workspace)
- A web browser

---

## Step 1: Create a Google Cloud Project

1. Open the [Google Cloud Console](https://console.cloud.google.com/).
2. Click the project dropdown at the top of the page → **New Project**.
3. Enter a project name, e.g. `drivestream-platform`.
4. Click **Create** and wait for the project to be provisioned.
5. Make sure the new project is **selected** in the top dropdown.

---

## Step 2: Enable the Google Drive API

1. In the Cloud Console, navigate to **APIs & Services → Library**
   (or use the search bar and type "API Library").
2. Search for **Google Drive API**.
3. Click on it and press **Enable**.

---

## Step 3: Configure the OAuth Consent Screen

1. Navigate to **APIs & Services → OAuth consent screen**.
2. Select **External** user type → **Create**.
3. Fill in:
   - **App name**: `DriveStream`
   - **User support email**: your email
   - **Developer contact email**: your email
4. Click **Save and Continue**.
5. On the **Scopes** page, click **Add or Remove Scopes**, search for
   `Google Drive API` and select `.../auth/drive` → **Update** → **Save and Continue**.
6. On the **Test users** page, click **+ Add Users**, enter your Gmail
   address → **Add** → **Save and Continue**.
7. Click **Back to Dashboard**.

> ⚠️ While the app is in "Testing" mode, only the test users you added
> can authorize. This is fine for development/personal use.

---

## Step 4: Create OAuth 2.0 Client ID

1. Navigate to **APIs & Services → Credentials**.
2. Click **+ Create Credentials → OAuth client ID**.
3. Choose **Application type**: **Desktop app**.
4. Name: `DriveStream Desktop` (or any name).
5. Click **Create**.
6. A dialog will show your Client ID and Client Secret.
7. Click **Download JSON** (the download button).
8. **Rename** the downloaded file to `credentials.json` and place it in
   the project root directory (`d:\kafka-google\credentials.json`).

> ⚠️ **Security Warning**: This file contains your client secret. **Never**
> commit it to version control. It is already listed in `.gitignore`.

---

## Step 5: Create a Folder on Google Drive

1. Open [Google Drive](https://drive.google.com/) in your browser.
2. Click **+ New → New folder**.
3. Name it `drivestream-data` (or any name you prefer).

---

## Step 6: Get the Folder ID

1. Open the folder in Google Drive.
2. Look at the URL in your browser's address bar:
   ```
   https://drive.google.com/drive/folders/1aBcDeFgHiJkLmNoPqRsTuVwXyZ
                                           └──────── THIS IS YOUR FOLDER ID ────────┘
   ```
3. Copy the folder ID.

---

## Step 7: Configure DriveStream

Open `src/main/resources/application.properties` and update:

```properties
drivestream.credentials-path=credentials.json
drivestream.root-folder-id=1aBcDeFgHiJkLmNoPqRsTuVwXyZ
```

Replace the folder ID with your actual folder ID from Step 6.

---

## Step 8: Run the Application

```bash
./mvnw clean compile exec:java
```

**First run only**: A browser window will open asking you to sign in to your
Google account and grant DriveStream access to Google Drive. After you approve:
- An access token and refresh token are saved to the `tokens/` directory
- Subsequent runs will use the saved token (no browser needed)

If everything is configured correctly, you'll see:
- Topics created on Google Drive
- Events produced and consumed
- Offsets committed

Open your `drivestream-data` folder in Google Drive to see the files.

---

## Troubleshooting

| Problem | Solution |
|---------|----------|
| `403 storageQuotaExceeded` | You're using a service account — switch to OAuth 2.0 (this guide) |
| `403 Forbidden / access_denied` | Make sure you added your email as a test user (Step 3.6) |
| `404 Not Found` | Double-check your `root-folder-id` in `application.properties` |
| `invalid_client` | Verify `credentials.json` is the correct OAuth Desktop Client JSON |
| `File not found: credentials.json` | Place the downloaded JSON in the project root directory |
| `Drive API not enabled` | Go to Cloud Console → APIs & Services → Library → Enable "Google Drive API" |
| Browser doesn't open | Copy the URL from the terminal and paste it in your browser manually |
| `redirect_uri_mismatch` | Make sure you created a **Desktop app** OAuth client, not a Web client |

---

## Security Best Practices

1. **Never commit credentials**: `credentials.json` and `tokens/` are in `.gitignore`.
2. **Token refresh**: The OAuth token auto-refreshes. Delete the `tokens/` folder to re-authenticate.
3. **Revoke access**: Visit [myaccount.google.com/permissions](https://myaccount.google.com/permissions) to revoke DriveStream's access at any time.
4. **Environment variables**: For different machines, set:
   ```bash
   set DRIVESTREAM_CREDENTIALS_PATH=C:\path\to\credentials.json
   set DRIVESTREAM_ROOT_FOLDER_ID=your-folder-id
   ```
