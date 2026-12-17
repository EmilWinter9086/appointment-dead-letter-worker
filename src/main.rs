mod queue_worker;

use queue_worker::{AppointmentJob, Decision, QueueClient};

fn main() {
    let client = QueueClient::from_env();
    let job = AppointmentJob {
        message_id: "message-2048".into(),
        appointment_id: "apt-2048".into(),
        patient_id: "patient-2048".into(),
        attempt: 3,
        max_attempts: 3,
    };

    match client.process(job) {
        Ok(Decision::DeadLettered { appointment_id }) => {
            println!("appointment {appointment_id} moved to the dead-letter queue");
        }
        Ok(Decision::Retry { appointment_id }) => println!("appointment {appointment_id} will retry"),
        Err(error) => {
            eprintln!("queue worker stopped: {error}");
            std::process::exit(1);
        }
    }
}
