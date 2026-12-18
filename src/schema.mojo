"""Column order from the bundled RustiFlow reference."""

comptime BASIC = 0
comptime CIDDS = 1
comptime CIC = 2
comptime RUSTIFLOW = 3
comptime NFSTREAM = 4
comptime CUSTOM = 5
comptime UNSW = 6
comptime NAMES = [
    StaticString("basic"),
    "cidds",
    "cic",
    "rustiflow",
    "nfstream",
    "custom",
    "unsw-nb15",
]


def header(schema: Int, clean: Bool) -> String:
    if schema == BASIC:
        var prefix = String(
            "src_port_iana,dst_port_iana,protocol,"
        ) if clean else String(
            "flow_id,source_ip,source_port,destination_ip,destination_port,"
            "protocol,first_timestamp,last_timestamp,"
        )
        prefix.write("duration,flow_expire_cause")
        return prefix^
    if schema == CIDDS:
        var prefix = String(
            "Src Port (IANA),Dst Port (IANA),Proto,"
        ) if clean else String(
            "Src IP,Src Port,Dst IP,Dst Port,Proto,Date first seen,"
        )
        prefix.write("Duration,Bytes,Packets,Flags")
        return prefix^
    if schema == CIC:
        var prefix = String(
            "Src Port (IANA),Dst Port (IANA),Protocol,"
        ) if clean else String(
            "Flow ID,Src IP,Src Port,Dst IP,Dst Port,Protocol,Timestamp,"
        )
        prefix.write(
            "Flow Duration,TCP Handshake Completed,TCP Reset Before Handshake,"
            "TCP Reset After Handshake,Total Fwd Packet,Total Bwd packets,"
            "Total Length of Fwd Packet,Total Length of Bwd Packet,"
            "Fwd Packet Length Max,Fwd Packet Length Min,"
            "Fwd Packet Length Mean,Fwd Packet Length Std,"
            "Bwd Packet Length Max,Bwd Packet Length Min,"
            "Bwd Packet Length Mean,Bwd Packet Length Std,Flow Bytes/s,"
            "Flow Packets/s,Flow IAT Mean,Flow IAT Std,Flow IAT Max,"
            "Flow IAT Min,Fwd IAT Total,Fwd IAT Mean,Fwd IAT Std,Fwd IAT Max,"
            "Fwd IAT Min,Bwd IAT Total,Bwd IAT Mean,Bwd IAT Std,Bwd IAT Max,"
            "Bwd IAT Min,Fwd PSH Flags,Bwd PSH Flags,Fwd URG Flags,"
            "Bwd URG Flags,Fwd RST Flags,Bwd RST Flags,Fwd Header Length,"
            "Bwd Header Length,Fwd Packets/s,Bwd Packets/s,Packet Length Min,"
            "Packet Length Max,Packet Length Mean,Packet Length Std,"
            "Packet Length Variance,FIN Flag Count,SYN Flag Count,"
            "RST Flag Count,PSH Flag Count,ACK Flag Count,URG Flag Count,"
            "CWR Flag Count,ECE Flag Count,Down/Up Ratio,Average Packet Size,"
            "Fwd Segment Size Avg,Bwd Segment Size Avg,Fwd Bytes/Bulk Avg,"
            "Fwd Packet/Bulk Avg,Fwd Bulk Rate Avg,Bwd Bytes/Bulk Avg,"
            "Bwd Packet/Bulk Avg,Bwd Bulk Rate Avg,Subflow Fwd Packets,"
            "Subflow Fwd Bytes,Subflow Bwd Packets,Subflow Bwd Bytes,"
            "FWD Init Win Bytes,Bwd Init Win Bytes,Fwd Act Data Pkts,"
            "Bwd Act Data Pkts,Fwd Seg Size Min,Bwd Seg Size Min,Active Mean,"
            "Active Std,Active Max,Active Min,Idle Mean,Idle Std,Idle Max,"
            "Idle Min,ICMP Code,ICMP Type,ICMP Echo Request Count,"
            "ICMP Echo Reply Count,ICMP Error Count,"
            "ICMP Destination Unreachable Count,Fwd TCP Retrans. Count,"
            "Bwd TCP Retrans. Count,Total TCP Retrans. Count,"
            "Total Connection Flow Time"
        )
        return prefix^
    if schema == RUSTIFLOW:
        var prefix = String(
            "source_port_iana,destination_port_iana,protocol,ip_version,"
            "source_ip_scope,destination_ip_scope,path_locality,"
            "flow_duration_us,flow_expire_cause,tcp_handshake_completed,"
            "tcp_reset_before_handshake,tcp_reset_after_handshake,"
            "tcp_close_style,"
        ) if clean else String(
            "flow_id,source_ip,source_port,destination_ip,destination_port,"
            "protocol,ip_version,source_ip_scope,destination_ip_scope,"
            "path_locality,timestamp_first,timestamp_last,flow_duration_us,"
            "flow_expire_cause,tcp_handshake_completed,"
            "tcp_reset_before_handshake,tcp_reset_after_handshake,"
            "tcp_close_style,first_timestamp_fwd,first_timestamp_bwd,"
            "last_timestamp_fwd,last_timestamp_bwd,"
        )
        prefix.write(
            "fwd_duration_ms,bwd_duration_ms,iat_total,iat_mean,iat_std,"
            "iat_max,iat_min,fwd_iat_total,fwd_iat_mean,fwd_iat_std,"
            "fwd_iat_max,fwd_iat_min,bwd_iat_total,bwd_iat_mean,bwd_iat_std,"
            "bwd_iat_max,bwd_iat_min,packet_count,packet_len_total,"
            "packet_len_mean,packet_len_max,packet_len_min,packet_len_std,"
            "fwd_packet_count,bwd_packet_count,fwd_packet_len_total,"
            "fwd_packet_len_mean,fwd_packet_len_std,fwd_packet_len_max,"
            "fwd_packet_len_min,bwd_packet_len_total,bwd_packet_len_mean,"
            "bwd_packet_len_std,bwd_packet_len_max,bwd_packet_len_min,"
            "header_len_total,header_len_mean,header_len_std,header_len_max,"
            "header_len_min,fwd_header_len_total,fwd_header_len_mean,"
            "fwd_header_len_std,fwd_header_len_max,fwd_header_len_min,"
            "bwd_header_len_total,bwd_header_len_mean,bwd_header_len_std,"
            "bwd_header_len_max,bwd_header_len_min,payload_len_total,"
            "payload_len_mean,payload_len_std,payload_len_max,payload_len_min,"
            "payload_len_variance,fwd_payload_len_total,fwd_payload_len_mean,"
            "fwd_payload_len_std,fwd_payload_len_max,fwd_payload_len_min,"
            "bwd_payload_len_total,bwd_payload_len_mean,bwd_payload_len_std,"
            "bwd_payload_len_max,bwd_payload_len_min,"
            "fwd_non_zero_payload_packets,bwd_non_zero_payload_packets,"
            "fwd_bulk_rate_s,bwd_bulk_rate_s,fwd_bulk_count,bwd_bulk_count,"
            "fwd_bulk_packets_total,fwd_bulk_packets_mean,fwd_bulk_packets_std,"
            "fwd_bulk_packets_max,fwd_bulk_packets_min,bwd_bulk_packets_total,"
            "bwd_bulk_packets_mean,bwd_bulk_packets_std,bwd_bulk_packets_max,"
            "bwd_bulk_packets_min,fwd_bulk_bytes_total,fwd_bulk_bytes_mean,"
            "fwd_bulk_bytes_std,fwd_bulk_bytes_max,fwd_bulk_bytes_min,"
            "bwd_bulk_bytes_total,bwd_bulk_bytes_mean,bwd_bulk_bytes_std,"
            "bwd_bulk_bytes_max,bwd_bulk_bytes_min,fwd_bulk_duration_total,"
            "fwd_bulk_duration_mean,fwd_bulk_duration_std,"
            "fwd_bulk_duration_max,fwd_bulk_duration_min,"
            "bwd_bulk_duration_total,bwd_bulk_duration_mean,"
            "bwd_bulk_duration_std,bwd_bulk_duration_max,bwd_bulk_duration_min,"
            "subflow_count,active_total,active_mean,active_std,active_max,"
            "active_min,idle_total,idle_mean,idle_std,idle_max,idle_min,"
            "icmp_type,icmp_code,icmp_echo_request_count,icmp_echo_reply_count,"
            "icmp_error_count,icmp_destination_unreachable_count,"
            "flow_retransmission_count,fwd_retransmission_count,"
            "bwd_retransmission_count,flow_duplicate_ack_count,"
            "fwd_duplicate_ack_count,bwd_duplicate_ack_count,"
            "flow_zero_window_count,fwd_zero_window_count,"
            "bwd_zero_window_count,fwd_init_window_size,bwd_init_window_size,"
            "window_size_total,window_size_mean,window_size_std,"
            "window_size_max,window_size_min,fwd_window_size_total,"
            "fwd_window_size_mean,fwd_window_size_std,fwd_window_size_max,"
            "fwd_window_size_min,bwd_window_size_total,bwd_window_size_mean,"
            "bwd_window_size_std,bwd_window_size_max,bwd_window_size_min,"
            "fwd_fin_flag_count,fwd_syn_flag_count,fwd_rst_flag_count,"
            "fwd_psh_flag_count,fwd_ack_flag_count,fwd_urg_flag_count,"
            "fwd_cwr_flag_count,fwd_ece_flag_count,bwd_fin_flag_count,"
            "bwd_syn_flag_count,bwd_rst_flag_count,bwd_psh_flag_count,"
            "bwd_ack_flag_count,bwd_urg_flag_count,bwd_cwr_flag_count,"
            "bwd_ece_flag_count,total_fin_flag_count,total_syn_flag_count,"
            "total_rst_flag_count,total_psh_flag_count,total_ack_flag_count,"
            "total_urg_flag_count,total_cwr_flag_count,total_ece_flag_count,"
            "flags,flow_bytes_s,flow_packets_s,fwd_bytes_s,fwd_packets_s,"
            "bwd_bytes_s,bwd_packets_s,fwd_subflow_packets_mean,"
            "fwd_subflow_bytes_mean,bwd_subflow_packets_mean,"
            "bwd_subflow_bytes_mean,up_down_ratio"
        )
        return prefix^
    if schema == NFSTREAM:
        var prefix = String(
            "src_port_iana,dst_port_iana,protocol,ip_version,"
            "bidirectional_duration_ms,bidirectional_packets,"
            "bidirectional_bytes,src2dst_duration_ms,src2dst_packets,"
            "src2dst_bytes,"
        ) if clean else String(
            "id,expiration_id,src_ip,src_port,dst_ip,dst_port,protocol,"
            "ip_version,bidirectional_first_seen_ms,bidirectional_last_seen_ms,"
            "bidirectional_duration_ms,bidirectional_packets,"
            "bidirectional_bytes,src2dst_first_seen_ms,src2dst_last_seen_ms,"
            "src2dst_duration_ms,src2dst_packets,src2dst_bytes,"
            "dst2src_first_seen_ms,dst2src_last_seen_ms,"
        )
        prefix.write(
            "dst2src_duration_ms,dst2src_packets,dst2src_bytes,"
            "bidirectional_min_ps,bidirectional_mean_ps,"
            "bidirectional_stddev_ps,bidirectional_max_ps,src2dst_min_ps,"
            "src2dst_mean_ps,src2dst_stddev_ps,src2dst_max_ps,dst2src_min_ps,"
            "dst2src_mean_ps,dst2src_stddev_ps,dst2src_max_ps,"
            "bidirectional_min_piat_ms,bidirectional_mean_piat_ms,"
            "bidirectional_stddev_piat_ms,bidirectional_max_piat_ms,"
            "src2dst_min_piat_ms,src2dst_mean_piat_ms,src2dst_stddev_piat_ms,"
            "src2dst_max_piat_ms,dst2src_min_piat_ms,dst2src_mean_piat_ms,"
            "dst2src_stddev_piat_ms,dst2src_max_piat_ms,"
            "bidirectional_syn_packets,bidirectional_cwr_packets,"
            "bidirectional_ece_packets,bidirectional_urg_packets,"
            "bidirectional_ack_packets,bidirectional_psh_packets,"
            "bidirectional_rst_packets,bidirectional_fin_packets,"
            "src2dst_syn_packets,src2dst_cwr_packets,src2dst_ece_packets,"
            "src2dst_urg_packets,src2dst_ack_packets,src2dst_psh_packets,"
            "src2dst_rst_packets,src2dst_fin_packets,dst2src_syn_packets,"
            "dst2src_cwr_packets,dst2src_ece_packets,dst2src_urg_packets,"
            "dst2src_ack_packets,dst2src_psh_packets,dst2src_rst_packets,"
            "dst2src_fin_packets"
        )
        return prefix^
    if schema == CUSTOM:
        var prefix = String("") if clean else String("flow_id,")
        prefix.write(
            "icmp_type,icmp_code,icmp_echo_request_count,icmp_echo_reply_count,"
            "icmp_error_count,icmp_destination_unreachable_count"
        )
        return prefix^
    if schema == UNSW:
        var names = String() if clean else String("srcip,sport,dstip,dsport,")
        names.write(
            "proto,state,dur,sbytes,dbytes,sttl,dttl,sloss,dloss,service,Sload,Dload,Spkts,Dpkts,swin,dwin,"
        )
        if not clean:
            names.write("stcpb,dtcpb,")
        names.write("smeansz,dmeansz,trans_depth,res_bdy_len,Sjit,Djit,")
        if not clean:
            names.write("Stime,Ltime,")
        names.write(
            "Sintpkt,Dintpkt,tcprtt,synack,ackdat,is_sm_ips_ports,ct_state_ttl,ct_flw_http_mthd,"
            "is_ftp_login,ct_ftp_cmd,ct_srv_src,ct_srv_dst,ct_dst_ltm,ct_src_ltm,ct_src_dport_ltm,"
            "ct_dst_sport_ltm,ct_dst_src_ltm"
        )
        return names^
    return String()
