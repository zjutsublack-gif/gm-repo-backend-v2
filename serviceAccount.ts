interface FirebaseServiceAccount {
  projectId: string;
  privateKey: string;
  clientEmail: string;
}

export function parseFirebaseServiceAccount(raw: string): FirebaseServiceAccount {
  let value: unknown;
  try {
    value = JSON.parse(raw.trim().replace(/^\uFEFF/, ''));
  } catch {
    throw new Error(
      'FIREBASE_SERVICE_ACCOUNT_JSON must be the complete valid JSON downloaded from Firebase Project settings → Service accounts. Do not paste firebase-applet-config.json or wrap the JSON object in quotes.',
    );
  }

  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('FIREBASE_SERVICE_ACCOUNT_JSON must contain a JSON object for a Firebase service account.');
  }

  const account = value as Record<string, unknown>;
  if (
    account.type !== 'service_account' ||
    typeof account.project_id !== 'string' ||
    typeof account.private_key !== 'string' ||
    typeof account.client_email !== 'string'
  ) {
    throw new Error(
      'FIREBASE_SERVICE_ACCOUNT_JSON is not a Firebase Admin service-account file. It must include type="service_account", project_id, private_key, and client_email.',
    );
  }

  return {
    projectId: account.project_id,
    privateKey: account.private_key.replace(/\\n/g, '\n'),
    clientEmail: account.client_email,
  };
}
