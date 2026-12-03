
use std::error::Error;

#[derive(Debug)]
pub struct Identity {
    pub agent_id: String,
    pub hostname: String,
}

impl Identity {
    pub fn new(agent_id: &str)
        -> Result<Self, Box<dyn Error>>
    {
        let hostname = hostname::get()?
            .to_string_lossy()
            .into_owned();

        Ok(Self {
            agent_id: agent_id.to_owned(),
            hostname,
        })
    }
}
