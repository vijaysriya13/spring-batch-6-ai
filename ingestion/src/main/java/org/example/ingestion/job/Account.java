package org.example.ingestion.job;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

/** Typed representation of one account row (37 fields). */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Account {
    private String accountId;          // 1
    private String customerId;         // 2
    private String firstName;          // 3
    private String lastName;           // 4
    private String email;              // 5
    private String phone;              // 6
    private String addressLine1;       // 7
    private String addressLine2;       // 8
    private String city;               // 9
    private String state;              // 10
    private String postalCode;         // 11
    private String country;            // 12
    private String accountType;        // 13
    private String accountStatus;      // 14
    private String currency;           // 15
    private BigDecimal balance;        // 16
    private BigDecimal availableBalance;// 17
    private BigDecimal creditLimit;    // 18
    private BigDecimal interestRate;   // 19
    private LocalDate openDate;        // 20
    private LocalDate lastActivityDate;// 21
    private LocalDate closeDate;       // 22
    private String branchCode;         // 23
    private String productCode;        // 24
    private Integer riskScore;         // 25
    private BigDecimal overdraftLimit; // 26
    private Boolean isActive;          // 27
    private Boolean isDormant;         // 28
    private String kycStatus;          // 29
    private String taxId;              // 30
    private String nationality;        // 31
    private LocalDate dateOfBirth;     // 32
    private String employmentStatus;   // 33
    private BigDecimal annualIncome;   // 34
    private LocalDateTime createdAt;   // 35
    private LocalDateTime updatedAt;   // 36
    private LocalDate bizDate;         // 37 — feed handoff date; part of the primary key
}
