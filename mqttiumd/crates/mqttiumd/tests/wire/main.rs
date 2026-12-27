//! Wire tests sharing a process. Process-wide fixtures and certified witnesses
//! keep separate integration targets.

#[path = "../support/certificates.rs"]
mod certificates;
#[path = "../support/journal.rs"]
mod journal;
#[path = "../support/passwords.rs"]
mod passwords;
#[path = "../support/recorded.rs"]
mod recorded;

mod acl_boot_wire;
mod acl_config;
mod auth_wait_wire;
mod certificates_wire;
mod closed_output;
mod codec_properties;
mod command_line;
mod concurrent_churn_refusals;
mod delivery_paths;
mod descriptor_limit_wire;
mod directives_wire;
mod disconnect_behind_wire;
mod disconnect_durability;
mod durable_payload_alteration_wire;
mod durable_qos2_legs_wire;
mod durable_route_wire;
mod event_text_wire;
mod fairness;
mod full_store_restart;
mod half_close_wire;
mod identity_wire;
mod journal_lines;
mod journal_refused_wire;
mod listeners_wire;
mod log_dest;
mod mosquitto_conf;
mod mosquitto_db_report;
mod mqtt311_codec;
mod packet_limit;
mod prefix_policy_wire;
mod publish_properties;
mod qos0_order_wire;
mod qos2_pubrel_order;
mod queue_bound_wire;
mod reactor_wake;
mod refused_publish_codec;
mod refused_publish_wire;
mod reload_wire;
mod restart_time_wire;
mod service_manager;
mod session_bounds_wire;
mod session_wire;
mod single_owner;
mod slow_client_wire;
mod stalled_reader_wire;
mod start_refusals;
mod stop_and_next_start;
mod store_file_modes;
mod store_options;
mod support;
mod sys_topics_wire;
mod tls_close_wire;
mod volatile_mode;
mod will_qos_wire;
mod wire_classes;
mod written_paths;
