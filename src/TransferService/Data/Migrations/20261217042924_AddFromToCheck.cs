using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace TransferMoney.TransferService.Data.Migrations
{
    /// <inheritdoc />
    public partial class AddFromToCheck : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AddCheckConstraint(
                name: "ck_transfers_from_to_different",
                table: "transfers",
                sql: "from_account_id <> to_account_id");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropCheckConstraint(
                name: "ck_transfers_from_to_different",
                table: "transfers");
        }
    }
}
