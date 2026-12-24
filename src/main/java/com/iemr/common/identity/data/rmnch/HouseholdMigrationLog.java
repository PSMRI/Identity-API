/*
* AMRIT – Accessible Medical Records via Integrated Technology 
* Integrated EHR (Electronic Health Records) Solution 
*
* Copyright (C) "Piramal Swasthya Management and Research Institute" 
*
* This file is part of AMRIT.
*
* This program is free software: you can redistribute it and/or modify
* it under the terms of the GNU General Public License as published by
* the Free Software Foundation, either version 3 of the License, or
* (at your option) any later version.
*
* This program is distributed in the hope that it will be useful,
* but WITHOUT ANY WARRANTY; without even the implied warranty of
* MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
* GNU General Public License for more details.
*
* You should have received a copy of the GNU General Public License
* along with this program.  If not, see https://www.gnu.org/licenses/.
*/
package com.iemr.common.identity.data.rmnch;

import java.sql.Timestamp;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import com.google.gson.annotations.Expose;

import lombok.Data;

/** FLW-1250: one row per Migrant In / Migrant Out change of a household; insert only. */
@Entity
@Table(name = "i_household_migration_log")
@Data
public class HouseholdMigrationLog {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	@Expose
	@Column(name = "migrationLogID")
	private Long migrationLogID;

	@Expose
	@Column(name = "houseoldId")
	private Long houseoldId;

	/** MIGRANT_IN or MIGRANT_OUT. */
	@Expose
	@Column(name = "migrationStatus")
	private String migrationStatus;

	/** Migrant In date, or Date of moving out. */
	@Expose
	@Column(name = "statusDate")
	private Timestamp statusDate;

	@Expose
	@Column(name = "changedBy")
	private String changedBy;

	@Expose
	@Column(name = "changedDate")
	private Timestamp changedDate;

	@Expose
	@Column(name = "ProviderServiceMapID")
	private Integer providerServiceMapID;

	@Expose
	@Column(name = "VanID")
	private Integer vanID;

	@Expose
	@Column(name = "ParkingPlaceID")
	private Integer parkingPlaceID;
}
