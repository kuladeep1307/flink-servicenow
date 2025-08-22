package com.kuladeep.flink;

public class Schema {
    public String sys_id;
    public String number;
    public String short_description;
    public String opened_at;
    public String priority;

    // Getters/Setters
    public String getSys_id() { return sys_id; }
    public void setSys_id(String sys_id) { this.sys_id = sys_id; }
    public String getNumber() { return number; }
    public void setNumber(String number) { this.number = number; }
    public String getShort_description() { return short_description; }
    public void setShort_description(String short_description) { this.short_description = short_description; }
    public String getOpened_at() { return opened_at; }
    public void setOpened_at(String opened_at) { this.opened_at = opened_at; }
    public String getPriority() { return priority; }
    public void setPriority(String priority) { this.priority = priority; }
}