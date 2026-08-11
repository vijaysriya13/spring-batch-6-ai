package org.example.ingestion.job;

import java.time.LocalDate;

/**
 * One row of a CUSTOMER delivery. Values are carried exactly as delivered — salutations and
 * punctuation intact — because cleansing belongs to the derivation, not the load.
 */
public class Customer {

    private String customerNbr;
    private String firstName;
    private String middleName;
    private String lastName;
    private String fullName;
    private LocalDate bizDate;

    public String getCustomerNbr() { return customerNbr; }
    public void setCustomerNbr(String customerNbr) { this.customerNbr = customerNbr; }

    public String getFirstName() { return firstName; }
    public void setFirstName(String firstName) { this.firstName = firstName; }

    public String getMiddleName() { return middleName; }
    public void setMiddleName(String middleName) { this.middleName = middleName; }

    public String getLastName() { return lastName; }
    public void setLastName(String lastName) { this.lastName = lastName; }

    public String getFullName() { return fullName; }
    public void setFullName(String fullName) { this.fullName = fullName; }

    public LocalDate getBizDate() { return bizDate; }
    public void setBizDate(LocalDate bizDate) { this.bizDate = bizDate; }
}
