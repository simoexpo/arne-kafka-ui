use super::error::ReadError;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use sha2::{Digest, Sha256, Sha512};

pub fn plain(username: &str, password: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(username.len() + password.len() + 2);
    out.push(0);
    out.extend_from_slice(username.as_bytes());
    out.push(0);
    out.extend_from_slice(password.as_bytes());
    out
}

#[derive(Clone, Copy)]
pub enum Mechanism {
    Sha256,
    Sha512,
}

impl Mechanism {
    pub fn name(self) -> &'static str {
        match self {
            Mechanism::Sha256 => "SCRAM-SHA-256",
            Mechanism::Sha512 => "SCRAM-SHA-512",
        }
    }

    fn hash(self, data: &[u8]) -> Vec<u8> {
        match self {
            Mechanism::Sha256 => Sha256::digest(data).to_vec(),
            Mechanism::Sha512 => Sha512::digest(data).to_vec(),
        }
    }

    fn block_size(self) -> usize {
        match self {
            Mechanism::Sha256 => 64,
            Mechanism::Sha512 => 128,
        }
    }

    fn hmac(self, key: &[u8], data: &[u8]) -> Vec<u8> {
        let key = if key.len() > self.block_size() {
            self.hash(key)
        } else {
            key.to_vec()
        };
        let mut ipad = vec![0x36u8; self.block_size()];
        let mut opad = vec![0x5cu8; self.block_size()];
        for (i, b) in key.iter().enumerate() {
            ipad[i] ^= b;
            opad[i] ^= b;
        }
        ipad.extend_from_slice(data);
        let inner = self.hash(&ipad);
        opad.extend_from_slice(&inner);
        self.hash(&opad)
    }

    fn pbkdf2(self, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
        let mut block = salt.to_vec();
        block.extend_from_slice(&1u32.to_be_bytes());
        let mut u = self.hmac(password, &block);
        let mut out = u.clone();
        for _ in 1..iterations {
            u = self.hmac(password, &u);
            for (o, b) in out.iter_mut().zip(&u) {
                *o ^= b;
            }
        }
        out
    }
}

pub struct Scram {
    mechanism: Mechanism,
    username: String,
    password: String,
    client_nonce: String,
    client_first_bare: String,
    server_signature: Vec<u8>,
}

impl Scram {
    pub fn new(mechanism: Mechanism, username: &str, password: &str) -> Self {
        let nonce: [u8; 24] = rand::random();
        Self::with_nonce(mechanism, username, password, &B64.encode(nonce))
    }

    pub fn with_nonce(mechanism: Mechanism, username: &str, password: &str, nonce: &str) -> Self {
        Scram {
            mechanism,
            username: username.replace('=', "=3D").replace(',', "=2C"),
            password: password.to_string(),
            client_nonce: nonce.to_string(),
            client_first_bare: String::new(),
            server_signature: Vec::new(),
        }
    }

    pub fn client_first(&mut self) -> Vec<u8> {
        self.client_first_bare = format!("n={},r={}", self.username, self.client_nonce);
        format!("n,,{}", self.client_first_bare).into_bytes()
    }

    pub fn client_final(&mut self, server_first: &[u8]) -> Result<Vec<u8>, ReadError> {
        let text = std::str::from_utf8(server_first)
            .map_err(|_| ReadError::Auth("SASL server message is not text".into()))?;
        let field = |name: &str| {
            text.split(',')
                .find_map(|part| part.strip_prefix(name))
                .ok_or_else(|| ReadError::Auth(format!("SASL server message lacks {name}")))
        };
        let nonce = field("r=")?;
        if !nonce.starts_with(&self.client_nonce) {
            return Err(ReadError::Auth(
                "SASL server nonce does not extend ours".into(),
            ));
        }
        let salt = B64
            .decode(field("s=")?)
            .map_err(|_| ReadError::Auth("SASL salt is not base64".into()))?;
        let iterations: u32 = field("i=")?
            .parse()
            .map_err(|_| ReadError::Auth("SASL iteration count is not a number".into()))?;

        let salted = self
            .mechanism
            .pbkdf2(self.password.as_bytes(), &salt, iterations);
        let client_key = self.mechanism.hmac(&salted, b"Client Key");
        let stored_key = self.mechanism.hash(&client_key);
        let without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!("{},{},{}", self.client_first_bare, text, without_proof);
        let client_signature = self.mechanism.hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&client_signature)
            .map(|(k, s)| k ^ s)
            .collect();
        let server_key = self.mechanism.hmac(&salted, b"Server Key");
        self.server_signature = self.mechanism.hmac(&server_key, auth_message.as_bytes());
        Ok(format!("{without_proof},p={}", B64.encode(proof)).into_bytes())
    }

    pub fn verify_server_final(&self, server_final: &[u8]) -> Result<(), ReadError> {
        let text = std::str::from_utf8(server_final)
            .map_err(|_| ReadError::Auth("SASL server message is not text".into()))?;
        let claimed = text
            .split(',')
            .find_map(|part| part.strip_prefix("v="))
            .ok_or_else(|| ReadError::Auth("SASL server sent no signature".into()))?;
        if B64.encode(&self.server_signature) == claimed {
            Ok(())
        } else {
            Err(ReadError::Auth(
                "SASL server signature does not match".into(),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_is_nul_separated_authzid_user_password() {
        assert_eq!(plain("user", "pencil"), b"\0user\0pencil".to_vec());
    }

    #[test]
    fn scram_sha256_matches_rfc_7677() {
        let mut scram =
            Scram::with_nonce(Mechanism::Sha256, "user", "pencil", "rOprNGfwEbeRWgbNEkqO");
        assert_eq!(
            scram.client_first(),
            b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO".to_vec()
        );
        let server_first =
            b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let client_final = scram.client_final(server_first).unwrap();
        assert_eq!(
            String::from_utf8(client_final).unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        scram
            .verify_server_final(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
    }

    #[test]
    fn scram_rejects_a_server_nonce_that_does_not_extend_ours() {
        let mut scram = Scram::with_nonce(Mechanism::Sha256, "user", "pencil", "abc");
        scram.client_first();
        let err = scram
            .client_final(b"r=zzz,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
            .unwrap_err();
        assert!(matches!(err, ReadError::Auth(_)));
    }

    #[test]
    fn scram_rejects_a_wrong_server_signature() {
        let mut scram =
            Scram::with_nonce(Mechanism::Sha256, "user", "pencil", "rOprNGfwEbeRWgbNEkqO");
        scram.client_first();
        scram
            .client_final(b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
            .unwrap();
        assert!(matches!(
            scram.verify_server_final(b"v=AAAA"),
            Err(ReadError::Auth(_))
        ));
    }
}
