package com.i2iacademy.kafka.model;

import java.io.Serializable;

public class AcademicRecord implements Serializable {
    private String studentId;
    private String studentName;
    private String courseName;
    private int grade;
    private long timestamp;

    // No-arg constructor (required for Jackson)
    public AcademicRecord() {}

    // Parameterized constructor
    public AcademicRecord(String studentId, String studentName, String courseName, int grade, long timestamp) {
        this.studentId = studentId;
        this.studentName = studentName;
        this.courseName = courseName;
        this.grade = grade;
        this.timestamp = timestamp;
    }

    // Getters & Setters
    public String getStudentId() {
        return studentId;
    }

    public void setStudentId(String studentId) {
        this.studentId = studentId;
    }

    public String getStudentName() {
        return studentName;
    }

    public void setStudentName(String studentName) {
        this.studentName = studentName;
    }

    public String getCourseName() {
        return courseName;
    }

    public void setCourseName(String courseName) {
        this.courseName = courseName;
    }

    public int getGrade() {
        return grade;
    }

    public void setGrade(int grade) {
        this.grade = grade;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "AcademicRecord{" +
                "studentId='" + studentId + '\'' +
                ", studentName='" + studentName + '\'' +
                ", courseName='" + courseName + '\'' +
                ", grade=" + grade +
                ", timestamp=" + timestamp +
                '}';
    }
}
